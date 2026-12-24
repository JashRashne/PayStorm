package kafka

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

type ask = func(context.Context) error

func frozen(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
func refused(context.Context) error    { return errors.New("refused") }
func works(context.Context) error      { return nil }

func TestOneWorkingBrokerIsEnough(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		if err := firstSuccess(ctx, []ask{frozen, refused, works}); err != nil || time.Since(start) != 0 {
			t.Errorf("got %v after %v", err, time.Since(start))
		}
	})
}

func TestNoWorkingBrokerIsAnError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		for _, asks := range [][]ask{nil, {refused}, {refused, frozen}} {
			if firstSuccess(ctx, asks) == nil {
				t.Errorf("%d brokers: want an error", len(asks))
			}
		}
	})
}
