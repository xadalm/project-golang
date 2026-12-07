package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"example.com/linkup/internal/admission"
	"example.com/linkup/internal/discovery"
	"example.com/linkup/internal/interaction"
	"example.com/linkup/internal/postgres"
	"example.com/linkup/internal/profiles"
	"example.com/linkup/internal/ranking"
	pb "example.com/linkup/internal/ranking/pb"
	"example.com/linkup/internal/readiness"
)

const (
	defaultLimit = 20
	maxLimit     = 50
)

var validID = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,32}$`)

type Server struct {
	profiles      *profiles.Service
	interactions  *interaction.Service
	commandBudget time.Duration
	logger        *slog.Logger
	admission     *admission.Controller
	ranker        ranking.RPCClient
	rankTimeout   time.Duration
	readWorkers   int
	dbReadiness   func() readiness.Snapshot
	requestIDs    atomic.Uint64
}

type Options struct {
	MaxActiveRequests int
	MaxQueuedRequests int
	ReadWorkers       int
	RankTimeout       time.Duration
	Ranker            ranking.RPCClient
	Readiness         func() readiness.Snapshot
}

func New(profileRepository profiles.Repository, interactions *interaction.Service, commandBudget time.Duration, logger *slog.Logger) (*Server, error) {
	rankTimeout := min(250*time.Millisecond, commandBudget)
	return NewWithOptions(profileRepository, interactions, commandBudget, logger, Options{
		MaxActiveRequests: 64,
		MaxQueuedRequests: 128,
		ReadWorkers:       2,
		RankTimeout:       rankTimeout,
	})
}

func NewWithOptions(profileRepository profiles.Repository, interactions *interaction.Service, commandBudget time.Duration, logger *slog.Logger, options Options) (*Server, error) {
	if profileRepository == nil || interactions == nil || commandBudget <= 0 {
		return nil, errors.New("profile repository, interaction service, and positive command budget are required")
	}
	if logger == nil {
		return nil, errors.New("logger is required")
	}
	if options.MaxActiveRequests < 1 || options.MaxQueuedRequests < 0 ||
		(options.ReadWorkers != 1 && options.ReadWorkers != 2) ||
		options.RankTimeout <= 0 || options.RankTimeout > commandBudget {
		return nil, errors.New("invalid request admission, read concurrency, or ranking timeout settings")
	}
	gate, err := admission.New(options.MaxActiveRequests, options.MaxQueuedRequests)
	if err != nil {
		return nil, err
	}
	if options.Readiness == nil {
		options.Readiness = func() readiness.Snapshot { return readiness.Snapshot{Ready: true} }
	}
	return &Server{
		profiles: profiles.NewService(profileRepository), interactions: interactions,
		commandBudget: commandBudget, logger: logger, admission: gate,
		ranker: options.Ranker, rankTimeout: options.RankTimeout,
		readWorkers: options.ReadWorkers, dbReadiness: options.Readiness,
	}, nil
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "live"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		snapshot := s.dbReadiness()
		if !snapshot.Ready || snapshot.Draining {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{
				"status": "not_ready", "database": snapshot,
				"admission": s.admission.Snapshot(),
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status": "ready", "database": snapshot,
			"admission": s.admission.Snapshot(),
		})
	})
	mux.Handle("GET /v1/me/discovery", s.withActor(http.HandlerFunc(s.discover)))
	mux.Handle("PUT /v1/me/likes/{targetID}", s.withActor(http.HandlerFunc(s.like)))
	mux.Handle("PUT /v1/me/blocks/{targetID}", s.withActor(http.HandlerFunc(s.block)))
	mux.Handle("GET /v1/me/pairs/{targetID}", s.withActor(http.HandlerFunc(s.inspect)))
	mux.Handle("GET /v1/profiles/{profileID}", s.withActor(http.HandlerFunc(s.getProfile)))
	mux.Handle("PUT /v1/profiles/{profileID}", s.withActor(http.HandlerFunc(s.updateProfile)))
	return s.requestLogging(s.admitRequests(mux))
}

func (s *Server) Drain() {
	s.admission.Drain()
}

func (s *Server) WaitIdle(ctx context.Context) error {
	return s.admission.WaitIdle(ctx)
}

func (s *Server) admitRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz", "/livez", "/readyz":
			next.ServeHTTP(w, r)
			return
		}
		release, err := s.admission.Acquire(r.Context())
		switch {
		case errors.Is(err, admission.ErrFull):
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusServiceUnavailable, "request_capacity_exceeded", "The service is at request capacity")
			return
		case errors.Is(err, admission.ErrDraining):
			writeError(w, http.StatusServiceUnavailable, "server_draining", "The server is shutting down")
			return
		case err != nil:
			return
		}
		defer release()
		if !s.dbReadiness().Ready {
			writeError(w, http.StatusServiceUnavailable, "database_unavailable", "The required database is not ready")
			return
		}
		next.ServeHTTP(w, r)
	})
}

type actorKey struct{}
type requestIDKey struct{}

func (s *Server) withActor(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		actor := r.Header.Get("X-Demo-User")
		if !validID.MatchString(actor) {
			writeError(w, http.StatusBadRequest, "invalid_demo_identity", "X-Demo-User is required and must be a valid user ID")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), s.commandBudget)
		defer cancel()
		if _, err := s.profiles.Get(ctx, actor); errors.Is(err, profiles.ErrNotFound) {
			writeError(w, http.StatusBadRequest, "invalid_demo_identity", "X-Demo-User does not identify a known user")
			return
		} else if err != nil {
			s.writeProfileError(w, r.WithContext(ctx), err)
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(ctx, actorKey{}, actor)))
	})
}

func routeLabel(r *http.Request) string {
	switch {
	case r.URL.Path == "/healthz":
		return "/healthz"
	case r.URL.Path == "/livez":
		return "/livez"
	case r.URL.Path == "/readyz":
		return "/readyz"
	case r.URL.Path == "/v1/me/discovery":
		return "/v1/me/discovery"
	case strings.HasPrefix(r.URL.Path, "/v1/me/likes/"):
		return "/v1/me/likes/{targetID}"
	case strings.HasPrefix(r.URL.Path, "/v1/me/blocks/"):
		return "/v1/me/blocks/{targetID}"
	case strings.HasPrefix(r.URL.Path, "/v1/me/pairs/"):
		return "/v1/me/pairs/{targetID}"
	case strings.HasPrefix(r.URL.Path, "/v1/profiles/"):
		return "/v1/profiles/{profileID}"
	default:
		return "unmatched"
	}
}

func (s *Server) discover(w http.ResponseWriter, r *http.Request) {
	if !rejectBody(w, r) {
		return
	}
	query, ok := parseDiscoveryQuery(w, r)
	if !ok {
		return
	}
	actor := r.Context().Value(actorKey{}).(string)
	subjectRecord, err := s.profiles.Get(r.Context(), actor)
	if err != nil {
		s.writeProfileError(w, r, err)
		return
	}
	profileRecords, excluded, err := s.readDiscoveryInputs(r.Context(), actor)
	if err != nil {
		s.writeProfileError(w, r, err)
		return
	}
	excludedSet := make(map[string]struct{}, len(excluded))
	for _, id := range excluded {
		excludedSet[id] = struct{}{}
	}
	candidates := make([]discovery.Profile, 0, len(profileRecords))
	profileByID := make(map[string]profiles.Profile, len(profileRecords))
	for _, profile := range profileRecords {
		if profile.ID == actor || !profile.Active || !contains(profile.Interests, query.interest) {
			continue
		}
		if _, isExcluded := excludedSet[profile.ID]; isExcluded {
			continue
		}
		candidates = append(candidates, toDiscoveryProfile(profile))
		profileByID[profile.ID] = profile
	}
	recommended := discovery.Discover(toDiscoveryProfile(subjectRecord), candidates)
	features := make([]*pb.RankCandidate, 0, len(recommended))
	itemByID := make(map[string]discoveryItem, len(recommended))
	for _, id := range recommended {
		profile := profileByID[id]
		common := commonInterestCount(subjectRecord.Interests, profile.Interests)
		features = append(features, &pb.RankCandidate{
			Id: id, SharedInterests: uint32(common), InterestCount: uint32(len(profile.Interests)),
		})
		itemByID[id] = discoveryItem{
			ID: id, Interests: append([]string{}, profile.Interests...),
			CommonInterests: common, InterestCount: len(profile.Interests),
		}
	}
	items := make([]discoveryItem, 0, len(recommended))
	rankingMode := ""
	fallback := false
	if query.ranked {
		rankingMode = "grpc"
		rankCtx, cancel := context.WithTimeout(r.Context(), s.rankTimeout)
		orderedIDs, rankErr := ranking.Rank(rankCtx, s.ranker, features)
		cancel()
		if rankErr != nil {
			if errors.Is(r.Context().Err(), context.Canceled) {
				return
			}
			if errors.Is(r.Context().Err(), context.DeadlineExceeded) {
				writeError(w, http.StatusGatewayTimeout, "command_timeout", "The request exceeded its end-to-end time budget")
				return
			}
			s.logger.Warn("ranking unavailable; using deterministic local order", "request_id", requestID(r), "error", rankErr)
			orderedIDs = ranking.Fallback(features)
			rankingMode = "fallback"
			fallback = true
		}
		for _, id := range orderedIDs {
			items = append(items, itemByID[id])
		}
	} else {
		for _, id := range recommended {
			items = append(items, itemByID[id])
		}
		sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	}
	start := min(query.offset, len(items))
	end := min(start+query.limit, len(items))
	writeJSON(w, http.StatusOK, discoveryResponse{
		Items: append([]discoveryItem{}, items[start:end]...), Limit: query.limit, Offset: query.offset,
		Ranking: rankingMode, Fallback: fallback,
	})
}

func (s *Server) readDiscoveryInputs(ctx context.Context, actor string) ([]profiles.Profile, []string, error) {
	if s.readWorkers == 1 {
		profilesList, err := s.profiles.List(ctx)
		if err != nil {
			return nil, nil, err
		}
		excluded, err := s.interactions.ExcludedTargets(ctx, actor)
		if err != nil {
			return nil, nil, err
		}
		return profilesList, excluded, nil
	}

	parallelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	type result struct {
		profiles []profiles.Profile
		excluded []string
		err      error
	}
	results := make(chan result, 2)
	var workers sync.WaitGroup
	workers.Add(2)
	go func() {
		defer workers.Done()
		value, err := s.profiles.List(parallelCtx)
		results <- result{profiles: value, err: err}
	}()
	go func() {
		defer workers.Done()
		value, err := s.interactions.ExcludedTargets(parallelCtx, actor)
		results <- result{excluded: value, err: err}
	}()
	go func() {
		workers.Wait()
		close(results)
	}()

	var profileList []profiles.Profile
	var excluded []string
	var firstErr error
	for result := range results {
		if result.err != nil && firstErr == nil {
			firstErr = result.err
			cancel()
		}
		if result.profiles != nil {
			profileList = result.profiles
		}
		if result.excluded != nil {
			excluded = result.excluded
		}
	}
	if firstErr != nil {
		return nil, nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	return profileList, excluded, nil
}

func (s *Server) like(w http.ResponseWriter, r *http.Request) {
	if !rejectBody(w, r) {
		return
	}
	target := r.PathValue("targetID")
	if !validID.MatchString(target) {
		writeError(w, http.StatusBadRequest, "invalid_target_id", "Target ID has an invalid format")
		return
	}
	actor := r.Context().Value(actorKey{}).(string)
	result, err := s.interactions.React(r.Context(), actor, target, interaction.StatusPending)
	if err != nil {
		s.writeInteractionError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, interactionResponse(result))
}

func (s *Server) block(w http.ResponseWriter, r *http.Request) {
	if !rejectBody(w, r) {
		return
	}
	target := r.PathValue("targetID")
	if !validID.MatchString(target) {
		writeError(w, http.StatusBadRequest, "invalid_target_id", "Target ID has an invalid format")
		return
	}
	actor := r.Context().Value(actorKey{}).(string)
	result, err := s.interactions.Block(r.Context(), actor, target)
	if err != nil {
		s.writeInteractionError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, interactionResponse(result))
}

func (s *Server) inspect(w http.ResponseWriter, r *http.Request) {
	if !rejectBody(w, r) {
		return
	}
	target := r.PathValue("targetID")
	if !validID.MatchString(target) {
		writeError(w, http.StatusBadRequest, "invalid_target_id", "Target ID has an invalid format")
		return
	}
	actor := r.Context().Value(actorKey{}).(string)
	result, err := s.interactions.Inspect(r.Context(), actor, target)
	if err != nil {
		s.writeInteractionError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, interactionResponse(result))
}

func (s *Server) getProfile(w http.ResponseWriter, r *http.Request) {
	if !rejectBody(w, r) {
		return
	}
	profileID := r.PathValue("profileID")
	if !validID.MatchString(profileID) {
		writeError(w, http.StatusBadRequest, "invalid_profile_id", "Profile ID has an invalid format")
		return
	}
	profile, err := s.profiles.Get(r.Context(), profileID)
	if err != nil {
		s.writeProfileError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, profileResponse(profile))
}

func (s *Server) updateProfile(w http.ResponseWriter, r *http.Request) {
	profileID := r.PathValue("profileID")
	if !validID.MatchString(profileID) {
		writeError(w, http.StatusBadRequest, "invalid_profile_id", "Profile ID has an invalid format")
		return
	}
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		writeError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/json")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	var request struct {
		ExpectedVersion *int64   `json:"expected_version"`
		Interests       []string `json:"interests"`
	}
	if err := decoder.Decode(&request); err != nil {
		var maxBytesError *http.MaxBytesError
		if errors.As(err, &maxBytesError) {
			writeError(w, http.StatusRequestEntityTooLarge, "body_too_large", "Profile body exceeds 4096 bytes")
		} else {
			writeError(w, http.StatusBadRequest, "invalid_json", "Profile body must be one valid JSON object")
		}
		return
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "invalid_json", "Profile body must contain exactly one JSON value")
		return
	}
	if request.ExpectedVersion == nil || request.Interests == nil {
		writeError(w, http.StatusBadRequest, "invalid_profile", "expected_version and interests are required")
		return
	}
	actor := r.Context().Value(actorKey{}).(string)
	profile, err := s.profiles.Update(r.Context(), actor, profileID, *request.ExpectedVersion, request.Interests)
	if err != nil {
		s.writeProfileError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, profileResponse(profile))
}

func (s *Server) writeInteractionError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(r.Context().Err(), context.Canceled) {
		return
	}
	switch {
	case errors.Is(err, interaction.ErrInvalidParticipant):
		writeError(w, http.StatusBadRequest, "invalid_participants", "Source and target must be different valid users")
	case errors.Is(err, interaction.ErrParticipantNotFound):
		writeError(w, http.StatusNotFound, "target_not_found", "A required participant was not found")
	case errors.Is(err, interaction.ErrParticipantInactive):
		writeError(w, http.StatusForbidden, "participant_inactive", "An inactive participant cannot interact")
	case errors.Is(err, interaction.ErrPairBlocked):
		writeError(w, http.StatusConflict, "user_blocked", "Interaction is disabled for this pair")
	case errors.Is(err, interaction.ErrInvalidAction):
		writeError(w, http.StatusConflict, "invalid_transition", "The requested transition is not allowed")
	case errors.Is(err, postgres.ErrDatabaseTimeout):
		writeError(w, http.StatusServiceUnavailable, "database_timeout", "The database operation exceeded its time budget")
	case errors.Is(err, context.DeadlineExceeded):
		s.logger.Error("interaction dependency timed out", "request_id", requestID(r), "error", err)
		writeError(w, http.StatusGatewayTimeout, "dependency_timeout", "The required dependency timed out")
	case errors.Is(err, interaction.ErrDependencyFailure):
		s.logger.Error("interaction dependency failed", "request_id", requestID(r), "error", err)
		writeError(w, http.StatusBadGateway, "dependency_failure", "The required dependency failed")
	case errors.Is(err, postgres.ErrCommitUnconfirmed):
		s.logError("database commit outcome unconfirmed", r, err)
		writeError(w, http.StatusServiceUnavailable, "commit_unconfirmed", "The result of the database commit is unknown; inspect state before retrying")
	case errors.Is(err, postgres.ErrTransactionRetryable):
		writeError(w, http.StatusServiceUnavailable, "transaction_retryable", "The database could not complete the transaction; retry after reading current state")
	case errors.Is(err, postgres.ErrDatabaseFailure):
		s.logError("database request failed", r, err)
		writeError(w, http.StatusServiceUnavailable, "database_unavailable", "The required database is unavailable")
	default:
		s.logError("interaction request failed", r, err)
		writeError(w, http.StatusInternalServerError, "internal_error", "An internal error occurred")
	}
}

func (s *Server) writeProfileError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(r.Context().Err(), context.Canceled) {
		return
	}
	switch {
	case errors.Is(err, profiles.ErrNotFound):
		writeError(w, http.StatusNotFound, "profile_not_found", "Profile was not found")
	case errors.Is(err, profiles.ErrForbidden):
		writeError(w, http.StatusForbidden, "profile_forbidden", "Only the profile owner may edit it")
	case errors.Is(err, profiles.ErrVersionConflict):
		writeError(w, http.StatusConflict, "version_conflict", "Profile changed; read the current version before editing again")
	case errors.Is(err, profiles.ErrInvalidProfile):
		writeError(w, http.StatusBadRequest, "invalid_profile", "Profile fields are invalid")
	case errors.Is(err, postgres.ErrCommitUnconfirmed):
		s.logError("profile commit outcome unconfirmed", r, err)
		writeError(w, http.StatusServiceUnavailable, "commit_unconfirmed", "The result of the database commit is unknown; read the profile before retrying")
	case errors.Is(err, postgres.ErrTransactionRetryable):
		writeError(w, http.StatusServiceUnavailable, "transaction_retryable", "The database could not complete the transaction; retry after reading current state")
	case errors.Is(err, postgres.ErrDatabaseTimeout):
		writeError(w, http.StatusServiceUnavailable, "database_timeout", "The database operation exceeded its time budget")
	case errors.Is(err, postgres.ErrDatabaseFailure):
		s.logError("profile database request failed", r, err)
		writeError(w, http.StatusServiceUnavailable, "database_unavailable", "The required database is unavailable")
	case errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusServiceUnavailable, "database_timeout", "The database operation exceeded its time budget")
	default:
		s.logError("profile request failed", r, err)
		writeError(w, http.StatusInternalServerError, "internal_error", "An internal error occurred")
	}
}

func (s *Server) requestLogging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := fmt.Sprintf("req-%016x", s.requestIDs.Add(1))
		w.Header().Set("X-Request-ID", id)
		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		started := time.Now()
		ctx := context.WithValue(r.Context(), requestIDKey{}, id)
		next.ServeHTTP(recorder, r.WithContext(ctx))
		s.logger.Info("http request",
			"request_id", id,
			"method", r.Method,
			"route", routeLabel(r),
			"status", recorder.status,
			"duration", time.Since(started),
		)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (w *statusRecorder) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func parseDiscoveryQuery(w http.ResponseWriter, r *http.Request) (discoveryQuery, bool) {
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_query", "Query string is malformed")
		return discoveryQuery{}, false
	}
	allowed := map[string]bool{"interest": true, "limit": true, "offset": true, "rank": true}
	for key, entries := range values {
		if !allowed[key] || len(entries) != 1 {
			writeError(w, http.StatusBadRequest, "invalid_query", "Unknown or repeated query parameter")
			return discoveryQuery{}, false
		}
	}
	interest := strings.TrimSpace(values.Get("interest"))
	if interest == "" || len(interest) > 64 {
		writeError(w, http.StatusBadRequest, "invalid_interest", "interest is required and must be at most 64 characters")
		return discoveryQuery{}, false
	}
	limit := defaultLimit
	offset := 0
	if value, ok := values["limit"]; ok {
		limit, err = strconv.Atoi(value[0])
		if err != nil || limit < 1 || limit > maxLimit {
			writeError(w, http.StatusBadRequest, "invalid_limit", "limit must be an integer from 1 to 50")
			return discoveryQuery{}, false
		}
	}
	if value, ok := values["offset"]; ok {
		offset, err = strconv.Atoi(value[0])
		if err != nil || offset < 0 {
			writeError(w, http.StatusBadRequest, "invalid_offset", "offset must be a non-negative integer")
			return discoveryQuery{}, false
		}
	}
	ranked := false
	if value, ok := values["rank"]; ok {
		if value[0] != "grpc" {
			writeError(w, http.StatusBadRequest, "invalid_rank_mode", "rank must be grpc when supplied")
			return discoveryQuery{}, false
		}
		ranked = true
	}
	return discoveryQuery{interest: interest, limit: limit, offset: offset, ranked: ranked}, true
}

type discoveryQuery struct {
	interest string
	limit    int
	offset   int
	ranked   bool
}

type discoveryItem struct {
	ID              string   `json:"id"`
	Interests       []string `json:"interests"`
	CommonInterests int      `json:"common_interests,omitempty"`
	InterestCount   int      `json:"interest_count,omitempty"`
}

type discoveryResponse struct {
	Items    []discoveryItem `json:"items"`
	Limit    int             `json:"limit"`
	Offset   int             `json:"offset"`
	Ranking  string          `json:"ranking,omitempty"`
	Fallback bool            `json:"fallback,omitempty"`
}

type pairResponse struct {
	UserID     string `json:"user_id"`
	TargetID   string `json:"target_id"`
	Status     string `json:"status"`
	Matched    bool   `json:"matched"`
	MatchedNow bool   `json:"matched_now"`
	Blocked    bool   `json:"blocked"`
	Changed    bool   `json:"changed"`
}

type profileResponseDTO struct {
	ID        string   `json:"id"`
	Active    bool     `json:"active"`
	Interests []string `json:"interests"`
	Version   int64    `json:"version"`
}

func interactionResponse(result interaction.Result) pairResponse {
	return pairResponse{
		UserID: result.Reaction.SourceID, TargetID: result.Reaction.TargetID,
		Status: string(result.Reaction.Status), Matched: result.Matched,
		MatchedNow: result.MatchedNow, Blocked: result.Blocked, Changed: result.Changed,
	}
}

func profileResponse(profile profiles.Profile) profileResponseDTO {
	return profileResponseDTO{
		ID: profile.ID, Active: profile.Active, Interests: append([]string{}, profile.Interests...),
		Version: profile.Version,
	}
}

func toDiscoveryProfile(profile profiles.Profile) discovery.Profile {
	return discovery.Profile{ID: profile.ID, Active: profile.Active, Interests: append([]string{}, profile.Interests...)}
}

type errorResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, errorResponse{Code: code, Message: message})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func rejectBody(w http.ResponseWriter, r *http.Request) bool {
	if r.Body == nil {
		return true
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1)
	data, err := io.ReadAll(r.Body)
	if err != nil || len(data) != 0 {
		writeError(w, http.StatusBadRequest, "body_not_allowed", "This route does not accept a request body")
		return false
	}
	return true
}

func contains(values []string, value string) bool {
	for _, item := range values {
		if item == value {
			return true
		}
	}
	return false
}

func commonInterestCount(left, right []string) int {
	shared := make(map[string]struct{}, len(left))
	for _, value := range left {
		shared[value] = struct{}{}
	}
	count := 0
	for _, value := range right {
		if _, ok := shared[value]; ok {
			count++
		}
	}
	return count
}

func requestID(r *http.Request) any {
	return r.Context().Value(requestIDKey{})
}

func (s *Server) logError(message string, r *http.Request, err error) {
	s.logger.Error(message, "request_id", requestID(r), "error", err)
}
