package pipeline

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// fakeSource hands out one batch, then asks the loop to stop.
type fakeSource struct {
	steps  *[]string
	stop   context.CancelFunc
	polled bool
}

func (f *fakeSource) Poll(context.Context) ([]*kgo.Record, error) {
	if f.polled {
		f.stop()
		return nil, nil
	}
	f.polled = true
	return []*kgo.Record{{Offset: 7}}, nil
}

func (f *fakeSource) Commit(context.Context, []*kgo.Record) error {
	*f.steps = append(*f.steps, "commit")
	return nil
}

// run fails the first failures attempts, then succeeds.
func run(t *testing.T, failures int) ([]string, error) {
	old := firstDelay
	firstDelay = time.Microsecond
	t.Cleanup(func() { firstDelay = old })
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	var steps []string
	err := Run(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)), &fakeSource{steps: &steps, stop: stop}, func(context.Context, []*kgo.Record) error {
		steps = append(steps, "store")
		if len(steps) <= failures {
			return errDown
		}
		return nil
	})
	return steps, err
}

var errDown = errors.New("database down")

func TestCommitsOnlyAfterStoring(t *testing.T) {
	steps, err := run(t, 0)
	if err != nil || !slices.Equal(steps, []string{"store", "commit"}) {
		t.Fatalf("steps = %v, err = %v", steps, err)
	}
}

func TestFailedStoreIsNotCommitted(t *testing.T) {
	steps, err := run(t, 100)
	if !errors.Is(err, errDown) || !slices.Equal(steps, []string{"store", "store", "store", "store", "store"}) {
		t.Fatalf("steps = %v, err = %v", steps, err)
	}
}

func TestShortFailureIsRetried(t *testing.T) {
	steps, err := run(t, 2)
	if err != nil || !slices.Equal(steps, []string{"store", "store", "store", "commit"}) {
		t.Fatalf("steps = %v, err = %v", steps, err)
	}
}
