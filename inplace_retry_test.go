package babelqueue_test

import (
	"context"
	"errors"
	"testing"
	"time"

	babelqueue "github.com/babelqueue/babelqueue-go"
)

// The optional InPlaceRetrier capability: the App offers it a failed delivery below the cap (a
// handler failure, or an unknown URN under fail) before Releaser and before a re-publish.

type retryInPlaceFake struct {
	*queueRecordingTransport
	handled bool
	err     error
	calls   int
	nexts   []string
	delays  []time.Duration
	rewinds int
}

func (i *retryInPlaceFake) RetryInPlace(_ context.Context, _ *babelqueue.ReceivedMessage, next string, delay time.Duration) (bool, error) {
	i.calls++
	i.nexts = append(i.nexts, next)
	i.delays = append(i.delays, delay)
	return i.handled, i.err
}

func (i *retryInPlaceFake) Rewind(context.Context, *babelqueue.ReceivedMessage) error {
	i.rewinds++
	return nil
}

func newInPlace(t *testing.T, urn string, handled bool, err error) *retryInPlaceFake {
	t.Helper()
	_, body := dropEnvelope(t, urn)
	return &retryInPlaceFake{
		queueRecordingTransport: &queueRecordingTransport{
			InMemoryTransport: babelqueue.NewInMemoryTransport(),
			next:              &babelqueue.ReceivedMessage{Body: body, Queue: "orders"},
		},
		handled: handled, err: err,
	}
}

// Taken: nothing is re-published and nothing is acknowledged; the transport got the body with
// attempts + 1 and the App's backoff delay.
func TestInPlaceRetryTakenLeavesTheMessageWithTheTransport(t *testing.T) {
	for _, tc := range []struct {
		name, urn string
		handle    bool
	}{{"handler failure", "urn:bq:orders:created", true}, {"unknown URN under fail", "urn:bq:orders:unmapped", false}} {
		t.Run(tc.name, func(t *testing.T) {
			tr := newInPlace(t, tc.urn, true, nil)
			app := babelqueue.NewApp(tr, babelqueue.WithMaxAttempts(3), babelqueue.WithRetryBackoff(4*time.Second))
			if tc.handle {
				app.Handle(tc.urn, failingHandlerForDrop)
			}
			drainOnce(t, app, 1)
			if tr.calls != 1 || tr.acks != 0 || len(tr.queues) != 0 {
				t.Fatalf("calls %d acks %d published %v, want one RetryInPlace and nothing else", tr.calls, tr.acks, tr.queues)
			}
			env, err := babelqueue.Decode([]byte(tr.nexts[0]))
			if err != nil || env.Attempts != 1 {
				t.Fatalf("next = %s (attempts %d, err %v), want the body re-encoded with attempts 1", tr.nexts[0], env.Attempts, err)
			}
			if tr.delays[0] != 4*time.Second {
				t.Fatalf("delay = %v, want the configured backoff of 4s", tr.delays[0])
			}
		})
	}
}

// Declined: the App re-publishes and acknowledges as before.
func TestInPlaceRetryDeclinedFallsBackToRepublish(t *testing.T) {
	tr := newInPlace(t, "urn:bq:orders:created", false, nil)
	app := babelqueue.NewApp(tr, babelqueue.WithMaxAttempts(3))
	app.Handle("urn:bq:orders:created", failingHandlerForDrop)
	drainOnce(t, app, 1)
	if tr.calls != 1 || tr.acks != 1 || len(tr.queues) != 1 || tr.queues[0] != "orders" {
		t.Fatalf("calls %d acks %d published %v, want the previous re-publish to orders and an ack", tr.calls, tr.acks, tr.queues)
	}
}

// ErrReleaseUnsupported counts as declined.
func TestInPlaceRetryReleaseUnsupportedFallsBack(t *testing.T) {
	tr := newInPlace(t, "urn:bq:orders:created", true, babelqueue.ErrReleaseUnsupported)
	app := babelqueue.NewApp(tr, babelqueue.WithMaxAttempts(3))
	app.Handle("urn:bq:orders:created", failingHandlerForDrop)
	drainOnce(t, app, 1)
	if tr.acks != 1 || len(tr.queues) != 1 {
		t.Fatalf("acks %d published %v, want the re-publish fallback", tr.acks, tr.queues)
	}
}

// Any other error leaves the message unsettled and handed back, like a failed re-publish.
func TestInPlaceRetryErrorLeavesTheMessageUnsettled(t *testing.T) {
	tr := newInPlace(t, "urn:bq:orders:created", true, errors.New("redis down"))
	var reported []error
	app := babelqueue.NewApp(tr, babelqueue.WithMaxAttempts(3), babelqueue.WithRewindPause(0),
		babelqueue.WithReleaseErrorHandler(func(_ context.Context, _ *babelqueue.ReceivedMessage, err error) { reported = append(reported, err) }))
	app.Handle("urn:bq:orders:created", failingHandlerForDrop)
	drainOnce(t, app, 1)
	if tr.acks != 0 || len(tr.queues) != 0 || tr.rewinds != 1 || len(reported) != 1 {
		t.Fatalf("acks %d published %v rewinds %d reported %v, want unsettled, rewound and reported", tr.acks, tr.queues, tr.rewinds, reported)
	}
}

// At the cap the capability is not consulted: the DLQ record or the logged drop takes over.
func TestInPlaceRetryIsNotOfferedAtTheCap(t *testing.T) {
	_, body := dropEnvelope(t, "urn:bq:orders:created")
	tr := newInPlace(t, "urn:bq:orders:created", true, nil)
	tr.next = &babelqueue.ReceivedMessage{Body: body, Queue: "orders", DeliveryCount: 3}
	app := babelqueue.NewApp(tr, babelqueue.WithMaxAttempts(3), babelqueue.WithDeadLetter(true))
	app.Handle("urn:bq:orders:created", failingHandlerForDrop)
	drainOnce(t, app, 1)
	if tr.calls != 0 || len(tr.queues) != 1 || tr.queues[0] != "orders.dlq" || tr.acks != 1 {
		t.Fatalf("calls %d published %v acks %d, want a DLQ record and an ack without RetryInPlace", tr.calls, tr.queues, tr.acks)
	}
}
