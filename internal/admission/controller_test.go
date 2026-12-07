package admission

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestCapacityQueueCancellationAndDrain(t *testing.T) {
	controller, err := New(1, 1)
	if err != nil {
		t.Fatal(err)
	}
	firstRelease, err := controller.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	waitCtx, cancelWait := context.WithCancel(context.Background())
	waitResult := make(chan error, 1)
	go func() {
		release, err := controller.Acquire(waitCtx)
		if release != nil {
			release()
		}
		waitResult <- err
	}()
	waitForSnapshot(t, controller, func(state Snapshot) bool { return state.Waiting == 1 })

	if _, err := controller.Acquire(context.Background()); !errors.Is(err, ErrFull) {
		t.Fatalf("third request error = %v, want ErrFull", err)
	}
	cancelWait()
	if err := <-waitResult; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled queued request error = %v", err)
	}
	waitForSnapshot(t, controller, func(state Snapshot) bool { return state.Waiting == 0 })

	firstRelease()
	secondRelease, err := controller.Acquire(context.Background())
	if err != nil {
		t.Fatalf("request should enter after the active request releases: %v", err)
	}
	controller.Drain()
	if _, err := controller.Acquire(context.Background()); !errors.Is(err, ErrDraining) {
		t.Fatalf("new request while draining error = %v, want ErrDraining", err)
	}
	idleCtx, cancelIdle := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancelIdle()
	if err := controller.WaitIdle(idleCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitIdle with active request = %v, want deadline", err)
	}
	secondRelease()
	if err := controller.WaitIdle(context.Background()); err != nil {
		t.Fatalf("WaitIdle after release: %v", err)
	}
	if state := controller.Snapshot(); state.Active != 0 || state.Waiting != 0 || !state.Draining {
		t.Fatalf("unexpected final admission state: %+v", state)
	}
}

func TestCanceledContextDoesNotAcquireAvailableSlot(t *testing.T) {
	controller, err := New(1, 0)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := controller.Acquire(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Acquire with cancelled context = %v, want context.Canceled", err)
	}
	if state := controller.Snapshot(); state.Active != 0 {
		t.Fatalf("cancelled request consumed a slot: %+v", state)
	}
}

func waitForSnapshot(t *testing.T, controller *Controller, predicate func(Snapshot) bool) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if predicate(controller.Snapshot()) {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("admission state did not reach expected condition: %+v", controller.Snapshot())
}
