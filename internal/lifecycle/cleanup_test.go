package lifecycle

import (
	"errors"
	"reflect"
	"testing"
)

func TestCloseReverseKeepsStartupCauseAndCleanupErrors(t *testing.T) {
	startupCause := errors.New("injected failure after opening first resource")
	rankerFailure := errors.New("ranker close failed")
	databaseFailure := errors.New("database close failed")
	var closed []string
	err := CloseReverse(startupCause,
		Resource{Name: "database", Close: func() error {
			closed = append(closed, "database")
			return databaseFailure
		}},
		Resource{Name: "profile transport", Close: func() error {
			closed = append(closed, "profile transport")
			return nil
		}},
		Resource{Name: "ranking client", Close: func() error {
			closed = append(closed, "ranking client")
			return rankerFailure
		}},
	)
	if !errors.Is(err, startupCause) || !errors.Is(err, rankerFailure) || !errors.Is(err, databaseFailure) {
		t.Fatalf("cleanup result lost an error cause: %v", err)
	}
	if want := []string{"ranking client", "profile transport", "database"}; !reflect.DeepEqual(closed, want) {
		t.Fatalf("cleanup order = %v, want %v", closed, want)
	}
}
