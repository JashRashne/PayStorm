package kafka

import (
	"context"
	"errors"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Ping reports whether any broker answers. It asks all of them at once. Asking
// one after another would let a single dead server use up all the time, and
// make every program look broken while the other brokers work.
func Ping(ctx context.Context, client *kgo.Client) error {
	var asks []func(context.Context) error
	for _, broker := range append(client.DiscoveredBrokers(), client.SeedBrokers()...) {
		asks = append(asks, func(ctx context.Context) error {
			req := kmsg.NewPtrMetadataRequest()
			req.Topics = []kmsg.MetadataRequestTopic{} // no topics, so the answer is small
			_, err := broker.Request(ctx, req)
			return err
		})
	}
	return firstSuccess(ctx, asks)
}

// firstSuccess returns nil as soon as one ask works, and stops the others.
func firstSuccess(ctx context.Context, asks []func(context.Context) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan error, len(asks)) // has room for all, so none gets stuck
	for _, ask := range asks {
		go func() { results <- ask(ctx) }()
	}
	err := errors.New("no brokers to ask")
	for range asks {
		if err = <-results; err == nil {
			return nil
		}
	}
	return err
}
