package readiness

import (
	"context"
	"errors"
	"sync"
	"time"
)

type Checker func(context.Context) error

type Snapshot struct {
	Ready       bool      `json:"ready"`
	CheckedAt   time.Time `json:"checked_at,omitempty"`
	LastSuccess time.Time `json:"last_success,omitempty"`
	Failures    int       `json:"consecutive_failures"`
	Recoveries  int       `json:"consecutive_successes"`
	Draining    bool      `json:"draining"`
}

type Monitor struct {
	checker      Checker
	interval     time.Duration
	probeTimeout time.Duration
	staleAfter   time.Duration
	recoverAfter int

	mu       sync.RWMutex
	snapshot Snapshot
}

func New(checker Checker, interval, probeTimeout, staleAfter time.Duration, recoverAfter int) (*Monitor, error) {
	if checker == nil || interval <= 0 || probeTimeout <= 0 || staleAfter <= interval || recoverAfter < 1 {
		return nil, errors.New("checker, positive intervals, stale window, and recovery count are required")
	}
	return &Monitor{
		checker: checker, interval: interval, probeTimeout: probeTimeout,
		staleAfter: staleAfter, recoverAfter: recoverAfter,
	}, nil
}

func (m *Monitor) Run(ctx context.Context) {
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()
	for {
		m.Probe(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (m *Monitor) Probe(parent context.Context) {
	ctx, cancel := context.WithTimeout(parent, m.probeTimeout)
	err := m.checker(ctx)
	cancel()

	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snapshot.CheckedAt = now
	if err != nil {
		m.snapshot.Failures++
		m.snapshot.Recoveries = 0
		m.snapshot.Ready = false
		return
	}
	m.snapshot.LastSuccess = now
	m.snapshot.Failures = 0
	if m.snapshot.Recoveries < m.recoverAfter {
		m.snapshot.Recoveries++
	}
	if !m.snapshot.Draining && m.snapshot.Recoveries >= m.recoverAfter {
		m.snapshot.Ready = true
	}
}

func (m *Monitor) Drain() {
	m.mu.Lock()
	m.snapshot.Draining = true
	m.snapshot.Ready = false
	m.mu.Unlock()
}

func (m *Monitor) Snapshot() Snapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	snapshot := m.snapshot
	if snapshot.LastSuccess.IsZero() || time.Since(snapshot.LastSuccess) > m.staleAfter {
		snapshot.Ready = false
	}
	return snapshot
}
