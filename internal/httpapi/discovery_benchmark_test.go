package httpapi

import (
	"context"
	"io"
	"log/slog"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"example.com/linkup/internal/admission"
	"example.com/linkup/internal/demo"
	"example.com/linkup/internal/interaction"
	"example.com/linkup/internal/memory"
	"example.com/linkup/internal/profiles"
)

type delayedProfiles struct {
	profiles.Repository
	tracker *readTracker
}

func (r delayedProfiles) ListProfiles(ctx context.Context) ([]profiles.Profile, error) {
	done, err := r.tracker.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	return r.Repository.ListProfiles(ctx)
}

type delayedInteractions struct {
	interaction.Repository
	tracker *readTracker
}

func (r delayedInteractions) ExcludedTargets(ctx context.Context, id string) ([]string, error) {
	done, err := r.tracker.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	return r.Repository.ExcludedTargets(ctx, id)
}

type readTracker struct {
	active int64
	peak   int64
}

func (r *readTracker) begin(ctx context.Context) (func(), error) {
	active := atomic.AddInt64(&r.active, 1)
	for peak := atomic.LoadInt64(&r.peak); active > peak; peak = atomic.LoadInt64(&r.peak) {
		if atomic.CompareAndSwapInt64(&r.peak, peak, active) {
			break
		}
	}
	timer := time.NewTimer(2 * time.Millisecond)
	select {
	case <-ctx.Done():
		timer.Stop()
		atomic.AddInt64(&r.active, -1)
		return nil, ctx.Err()
	case <-timer.C:
		return func() { atomic.AddInt64(&r.active, -1) }, nil
	}
}

func BenchmarkDiscoveryInputReads(b *testing.B) {
	var baselineProfiles []profiles.Profile
	var baselineExcluded []string
	for _, clients := range []int{1, 8} {
		for _, workers := range []int{1, 2} {
			name := map[int]string{1: "sequential", 2: "two_workers"}[workers]
			clientName := map[int]string{1: "one_client", 8: "eight_clients"}[clients]
			b.Run(clientName+"/"+name, func(b *testing.B) {
				tracker := &readTracker{}
				profileRepository := delayedProfiles{Repository: memory.NewProfiles(demo.Profiles()), tracker: tracker}
				interactionRepository := delayedInteractions{Repository: memory.NewInteractions(), tracker: tracker}
				gate, err := admission.New(64, 128)
				if err != nil {
					b.Fatal(err)
				}
				server := &Server{
					profiles:     profiles.NewService(profileRepository),
					interactions: interaction.NewService(interactionRepository, nil),
					readWorkers:  workers, admission: gate,
					logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
				}
				gotProfiles, gotExcluded, err := server.readDiscoveryInputs(context.Background(), "u1")
				if err != nil {
					b.Fatal(err)
				}
				if workers == 1 && clients == 1 {
					baselineProfiles, baselineExcluded = gotProfiles, gotExcluded
				} else if !reflect.DeepEqual(gotProfiles, baselineProfiles) || !reflect.DeepEqual(gotExcluded, baselineExcluded) {
					b.Fatal("sequential and concurrent input reads returned different data")
				}
				b.ReportAllocs()
				b.SetParallelism(clients)
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						if _, _, err := server.readDiscoveryInputs(context.Background(), "u1"); err != nil {
							b.Error(err)
						}
					}
				})
				b.ReportMetric(float64(atomic.LoadInt64(&tracker.peak)), "peak-read-ops")
			})
		}
	}
}
