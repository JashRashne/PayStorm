package pipeline

import (
	"context"
	"errors"
	"slices"
	"testing"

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

func run(handleErr error) ([]string, error) {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	var steps []string
	err := Run(ctx, &fakeSource{steps: &steps, stop: stop}, func(context.Context, []*kgo.Record) error {
		steps = append(steps, "store")
		return handleErr
	})
	return steps, err
}

func TestCommitsOnlyAfterStoring(t *testing.T) {
	steps, err := run(nil)
	if err != nil || !slices.Equal(steps, []string{"store", "commit"}) {
		t.Fatalf("steps = %v, err = %v", steps, err)
	}
}

func TestFailedStoreIsNotCommitted(t *testing.T) {
	boom := errors.New("database down")
	steps, err := run(boom)
	if !errors.Is(err, boom) || !slices.Equal(steps, []string{"store"}) {
		t.Fatalf("steps = %v, err = %v", steps, err)
	}
}
