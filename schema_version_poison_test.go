package babelqueue_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	babelqueue "github.com/babelqueue/babelqueue-go"
)

// message-envelope.md §8 rule 2 / error-handling.md §7: a body whose meta.schema_version is
// missing, null or not 1 is poison. The handler registered for its URN never runs and the body
// is dead-lettered with reason "poison" on the first delivery.
func TestAppUnsupportedSchemaVersionIsPoisonAndNeverReachesTheHandler(t *testing.T) {
	const urn = "urn:babel:orders:created"
	bodies := map[string]string{
		"schema_version 2":    `{"job":"` + urn + `","trace_id":"t","data":{"order_id":1},"meta":{"schema_version":2}}`,
		"schema_version 0":    `{"job":"` + urn + `","trace_id":"t","data":{"order_id":1},"meta":{"schema_version":0}}`,
		"schema_version null": `{"job":"` + urn + `","trace_id":"t","data":{"order_id":1},"meta":{"schema_version":null}}`,
		"schema_version gone": `{"job":"` + urn + `","trace_id":"t","data":{"order_id":1},"meta":{"id":"x"}}`,
		"meta missing":        `{"job":"` + urn + `","trace_id":"t","data":{"order_id":1}}`,
	}
	for name, body := range bodies {
		for _, routeURN := range []string{"", urn} {
			t.Run(name+"/route="+routeURN, func(t *testing.T) {
				tr := &queueRecordingTransport{
					InMemoryTransport: babelqueue.NewInMemoryTransport(),
					next:              &babelqueue.ReceivedMessage{Body: body, Queue: "orders", RouteURN: routeURN},
				}
				app := babelqueue.NewApp(tr, babelqueue.WithMaxAttempts(3), babelqueue.WithDeadLetter(true))
				calls := 0
				app.Handle(urn, func(context.Context, babelqueue.Envelope) error { calls++; return nil })
				if _, err := app.Drain(context.Background(), "orders", 1); err != nil {
					t.Fatal(err)
				}
				if calls != 0 {
					t.Fatalf("handler ran %d times for an unsupported schema version", calls)
				}
				if len(tr.queues) != 1 || tr.queues[0] != "orders.dlq" {
					t.Fatalf("published to %v, want exactly one write to orders.dlq (no retry)", tr.queues)
				}
				var rec struct {
					DeadLetter struct {
						Reason string `json:"reason"`
					} `json:"dead_letter"`
				}
				if err := json.Unmarshal([]byte(tr.bodies[0]), &rec); err != nil || rec.DeadLetter.Reason != "poison" {
					t.Fatalf("record %s: reason %q (err %v), want poison", tr.bodies[0], rec.DeadLetter.Reason, err)
				}
				if tr.acks != 1 {
					t.Errorf("acks = %d, want 1 after the dead-letter write", tr.acks)
				}
			})
		}
	}
}

// A routing override names the handler, not the schema: a body without a supported
// meta.schema_version is poison even when the transport supplied its identity.
func TestAppRouteURNDoesNotRescueAVersionlessBody(t *testing.T) {
	const routeURN = "urn:babel:orders:refunded"
	tr := &routeTransport{
		InMemoryTransport: babelqueue.NewInMemoryTransport(),
		next:              &babelqueue.ReceivedMessage{Body: `{"trace_id":"t","data":{"order_id":1}}`, Queue: "orders", RouteURN: routeURN},
	}
	app := babelqueue.NewApp(tr, babelqueue.WithMaxAttempts(3), babelqueue.WithDeadLetter(true))
	calls := 0
	app.Handle(routeURN, func(context.Context, babelqueue.Envelope) error { calls++; return nil })
	if _, err := app.Drain(context.Background(), "orders", 1); err != nil {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Errorf("handler ran %d times for a body without meta.schema_version", calls)
	}
}

// nativeRecordingTransport is the SQS / Azure Service Bus shape: it implements NativeSettler and
// records the reason and description of every native settle.
type nativeRecordingTransport struct {
	*queueRecordingTransport
	native       int
	reason, desc string
}

func (n *nativeRecordingTransport) SettleNative(_ context.Context, _ *babelqueue.ReceivedMessage, reason, description string) error {
	n.native++
	n.reason, n.desc = reason, description
	return nil
}

const versionlessBody = `{"job":"urn:babel:orders:created","trace_id":"t","data":{"order_id":1},"meta":{"schema_version":2}}`

// ADR-0037 decision 2 through the version gate: with dead-lettering off the unsupported-version
// body follows the same poison branches as an undecodable one, and the handler never runs.
func TestAppUnsupportedSchemaVersionFollowsThePoisonBranchesWithDeadLetterOff(t *testing.T) {
	const urn = "urn:babel:orders:created"
	handler := func(calls *int) babelqueue.Handler {
		return func(context.Context, babelqueue.Envelope) error { *calls++; return nil }
	}

	t.Run("strategy delete acks and drops it", func(t *testing.T) {
		tr := &queueRecordingTransport{
			InMemoryTransport: babelqueue.NewInMemoryTransport(),
			next:              &babelqueue.ReceivedMessage{Body: versionlessBody, Queue: "orders"},
		}
		app := babelqueue.NewApp(tr, babelqueue.WithUnknownURNStrategy(babelqueue.StrategyDelete))
		calls := 0
		app.Handle(urn, handler(&calls))
		if _, err := app.Drain(context.Background(), "orders", 1); err != nil {
			t.Fatal(err)
		}
		if calls != 0 || tr.acks != 1 || len(tr.queues) != 0 {
			t.Fatalf("calls %d acks %d published %v, want 0 / 1 / none", calls, tr.acks, tr.queues)
		}
	})

	t.Run("a transport without a native mechanism retries a bounded number of times, then drops it", func(t *testing.T) {
		tr := babelqueue.NewInMemoryTransport()
		app := babelqueue.NewApp(tr, babelqueue.WithDefaultQueue("orders"), babelqueue.WithMaxAttempts(3))
		calls := 0
		app.Handle(urn, handler(&calls))
		if err := tr.Publish(context.Background(), "orders", versionlessBody); err != nil {
			t.Fatal(err)
		}
		processed, err := app.Drain(context.Background(), "orders", 10)
		if err != nil {
			t.Fatal(err)
		}
		if calls != 0 {
			t.Fatalf("handler ran %d times", calls)
		}
		if processed != 3 {
			t.Errorf("processed %d deliveries, want 3 (WithMaxAttempts(3))", processed)
		}
		if tr.Size("orders") != 0 || tr.Size("orders.dlq") != 0 {
			t.Errorf("orders=%d dlq=%d, want both empty (dropped, nothing dead-lettered)", tr.Size("orders"), tr.Size("orders.dlq"))
		}
	})

	t.Run("a NativeSettler transport settles it natively on the first delivery", func(t *testing.T) {
		tr := &nativeRecordingTransport{queueRecordingTransport: &queueRecordingTransport{
			InMemoryTransport: babelqueue.NewInMemoryTransport(),
			next:              &babelqueue.ReceivedMessage{Body: versionlessBody, Queue: "orders"},
		}}
		app := babelqueue.NewApp(tr, babelqueue.WithMaxAttempts(3))
		calls := 0
		app.Handle(urn, handler(&calls))
		if _, err := app.Drain(context.Background(), "orders", 1); err != nil {
			t.Fatal(err)
		}
		if calls != 0 || tr.native != 1 || tr.acks != 0 || len(tr.queues) != 0 {
			t.Fatalf("calls %d native %d acks %d published %v, want 0 / 1 / 0 / none", calls, tr.native, tr.acks, tr.queues)
		}
		if tr.reason != "poison" || tr.desc != "the body has no supported meta.schema_version" {
			t.Errorf("native settle reason %q description %q", tr.reason, tr.desc)
		}
	})
}

// The poison cause names the version the body carried; a missing meta, a missing field and a
// null all read "missing or null" instead of a 0 the body never had.
func TestAppUnsupportedSchemaVersionCauseIsReadable(t *testing.T) {
	for body, want := range map[string]string{
		versionlessBody: "unsupported meta.schema_version: 2",
		`{"job":"urn:babel:orders:created","trace_id":"t","data":{}}`:                                "unsupported meta.schema_version: missing or null",
		`{"job":"urn:babel:orders:created","trace_id":"t","data":{},"meta":{"schema_version":null}}`: "unsupported meta.schema_version: missing or null",
	} {
		tr := &queueRecordingTransport{
			InMemoryTransport: babelqueue.NewInMemoryTransport(),
			next:              &babelqueue.ReceivedMessage{Body: body, Queue: "orders"},
		}
		app := babelqueue.NewApp(tr, babelqueue.WithDeadLetter(true))
		if _, err := app.Drain(context.Background(), "orders", 1); err != nil {
			t.Fatal(err)
		}
		var rec struct {
			DeadLetter struct {
				Error string `json:"error"`
			} `json:"dead_letter"`
		}
		if len(tr.bodies) != 1 || json.Unmarshal([]byte(tr.bodies[0]), &rec) != nil || !strings.HasSuffix(rec.DeadLetter.Error, want) {
			t.Errorf("body %s: dead_letter.error %q, want suffix %q", body, rec.DeadLetter.Error, want)
		}
	}
}
