package readiness

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestMonitorRequiresRecoveryThresholdAndDrainStaysClosed(t *testing.T) {
	available := false
	monitor, err := New(func(context.Context) error {
		if !available {
			return errors.New("database down")
		}
		return nil
	}, time.Second, time.Second, 5*time.Second, 2)
	if err != nil {
		t.Fatal(err)
	}
	monitor.Probe(context.Background())
	if monitor.Snapshot().Ready {
		t.Fatal("monitor became ready after a failed probe")
	}
	available = true
	monitor.Probe(context.Background())
	if monitor.Snapshot().Ready {
		t.Fatal("monitor became ready before the recovery threshold")
	}
	monitor.Probe(context.Background())
	if !monitor.Snapshot().Ready {
		t.Fatal("monitor did not become ready after the recovery threshold")
	}
	monitor.Drain()
	monitor.Probe(context.Background())
	if monitor.Snapshot().Ready || !monitor.Snapshot().Draining {
		t.Fatalf("successful probe reopened readiness during drain: %+v", monitor.Snapshot())
	}
}
