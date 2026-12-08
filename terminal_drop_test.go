package babelqueue_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"

	babelqueue "github.com/babelqueue/babelqueue-go"
)

// ADR-0044 (X-29): with dead-lettering off a message the App itself gives up on is a TERMINAL DROP:
// it is acknowledged, nothing is written to a DLQ, and exactly one warning carries reason, meta_id,
// trace_id, queue and (when known) attempts. A silent drop is a bug.

// dropLog is one captured log record.
type dropLog struct {
	level slog.Level
	msg   string
	attrs map[string]string
}

type dropCapture struct {
	mu   sync.Mutex
	recs []dropLog
}

func (c *dropCapture) Enabled(context.Context, slog.Level) bool { return true }
func (c *dropCapture) WithAttrs([]slog.Attr) slog.Handler       { return c }
func (c *dropCapture) WithGroup(string) slog.Handler            { return c }
func (c *dropCapture) Handle(_ context.Context, r slog.Record) error {
	l := dropLog{level: r.Level, msg: r.Message, attrs: map[string]string{}}
	r.Attrs(func(a slog.Attr) bool {
		l.attrs[a.Key] = a.Value.String()
		return true
	})
	c.mu.Lock()
	c.recs = append(c.recs, l)
	c.mu.Unlock()
	return nil
}

// warnings returns the warning-or-worse records captured so far.
func (c *dropCapture) warnings() []dropLog {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []dropLog
	for _, r := range c.recs {
		if r.level >= slog.LevelWarn {
			out = append(out, r)
		}
	}
	return out
}

// captureLogs replaces the default logger for the test (these tests do not run in parallel).
func captureLogs(t *testing.T) *dropCapture {
	t.Helper()
	c := &dropCapture{}
	prev := slog.Default()
	slog.SetDefault(slog.New(c))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return c
}

// requireOneDrop asserts exactly one warning, with the given reason and the identifying fields.
func requireOneDrop(t *testing.T, c *dropCapture, reason string, env *babelqueue.Envelope, queue, attempts string) {
	t.Helper()
	w := c.warnings()
	if len(w) != 1 {
		t.Fatalf("warnings = %d (%+v), want exactly one", len(w), w)
	}
	got := w[0].attrs
	if got["reason"] != reason {
		t.Errorf("reason = %q, want %q (%+v)", got["reason"], reason, w[0])
	}
	if got["queue"] != queue {
		t.Errorf("queue = %q, want %q", got["queue"], queue)
	}
	wantID, wantTrace := "", ""
	if env != nil {
		wantID, wantTrace = env.Meta.ID, env.TraceID
	}
	if got["meta_id"] != wantID || got["trace_id"] != wantTrace {
		t.Errorf("meta_id/trace_id = %q/%q, want %q/%q", got["meta_id"], got["trace_id"], wantID, wantTrace)
	}
	if env != nil && (wantID == "" || wantTrace == "") {
		t.Fatalf("test envelope has no id/trace: %+v", env)
	}
	gotAttempts, has := got["attempts"]
	switch {
	case attempts == "" && has:
		t.Errorf("attempts = %q, want the field omitted", gotAttempts)
	case attempts != "" && gotAttempts != attempts:
		t.Errorf("attempts = %q (present %v), want %q", gotAttempts, has, attempts)
	}
}

func dropEnvelope(t *testing.T, urn string) (babelqueue.Envelope, string) {
	t.Helper()
	env, err := babelqueue.Make(urn, map[string]any{"n": 1}, babelqueue.WithQueue("orders"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := env.Encode()
	if err != nil {
		t.Fatal(err)
	}
	return env, string(b)
}

func drainOnce(t *testing.T, app *babelqueue.App, max int) {
	t.Helper()
	if _, err := app.Drain(context.Background(), "orders", max); err != nil {
		t.Fatal(err)
	}
}

// dlTransport adds the DeadLetterer capability to the recording transport: a call means a DLQ write.
type dlTransport struct {
	*queueRecordingTransport
	deadLetters int
}

func (d *dlTransport) DeadLetter(context.Context, *babelqueue.ReceivedMessage, string, string) error {
	d.deadLetters++
	return nil
}

func TestTerminalDropExhaustedHandlerFailure(t *testing.T) {
	logs := captureLogs(t)
	env, body := dropEnvelope(t, "urn:bq:orders:created")
	tr := babelqueue.NewInMemoryTransport()
	app := babelqueue.NewApp(tr, babelqueue.WithDefaultQueue("orders"), babelqueue.WithMaxAttempts(3))
	calls := 0
	app.Handle("urn:bq:orders:created", func(context.Context, babelqueue.Envelope) error { calls++; return errors.New("boom") })
	if err := tr.Publish(context.Background(), "orders", body); err != nil {
		t.Fatal(err)
	}
	drainOnce(t, app, 0)

	if calls != 3 {
		t.Fatalf("handler ran %d times, want 3 (the cap)", calls)
	}
	if tr.Size("orders") != 0 || tr.Size("orders.dlq") != 0 {
		t.Fatalf("orders=%d dlq=%d, want both empty (acked, nothing written)", tr.Size("orders"), tr.Size("orders.dlq"))
	}
	// The retries before the cap are not drops: one warning, at the end.
	requireOneDrop(t, logs, "exhausted", &env, "orders", "3")
}

func TestTerminalDropUnknownURNFailIsBounded(t *testing.T) {
	logs := captureLogs(t)
	env, body := dropEnvelope(t, "urn:bq:orders:unmapped")
	tr := babelqueue.NewInMemoryTransport()
	app := babelqueue.NewApp(tr, babelqueue.WithDefaultQueue("orders"), babelqueue.WithMaxAttempts(3))
	if err := tr.Publish(context.Background(), "orders", body); err != nil {
		t.Fatal(err)
	}
	drainOnce(t, app, 0) // three deliveries, then the drop
	if tr.Size("orders") != 0 || tr.Size("orders.dlq") != 0 {
		t.Fatalf("orders=%d dlq=%d, want both empty", tr.Size("orders"), tr.Size("orders.dlq"))
	}
	requireOneDrop(t, logs, "unknown_urn", &env, "orders", "3")
}

func TestTerminalDropDeadLetterStrategyNeverWritesWhileDLQIsOff(t *testing.T) {
	for _, withCapability := range []bool{false, true} {
		t.Run(fmt.Sprintf("DeadLetterer=%v", withCapability), func(t *testing.T) {
			logs := captureLogs(t)
			env, body := dropEnvelope(t, "urn:bq:orders:unmapped")
			rec := &queueRecordingTransport{
				InMemoryTransport: babelqueue.NewInMemoryTransport(),
				next:              &babelqueue.ReceivedMessage{Body: body, Queue: "orders"},
			}
			var tr babelqueue.Transport = rec
			dl := &dlTransport{queueRecordingTransport: rec}
			if withCapability {
				tr = dl
			}
			var observed []babelqueue.DeadLetterEvent
			app := babelqueue.NewApp(tr, babelqueue.WithUnknownURNStrategy(babelqueue.StrategyDeadLetter),
				babelqueue.WithDeadLetterObserver(func(_ context.Context, e babelqueue.DeadLetterEvent) { observed = append(observed, e) }))
			drainOnce(t, app, 1)

			if len(rec.queues) != 0 || dl.deadLetters != 0 {
				t.Fatalf("published %v / DeadLetter calls %d: the DLQ must not be written", rec.queues, dl.deadLetters)
			}
			if rec.acks != 1 {
				t.Fatalf("acks = %d, want 1", rec.acks)
			}
			if len(observed) != 0 {
				t.Fatalf("dead-letter observer called for a drop: %+v", observed)
			}
			requireOneDrop(t, logs, "dead_letter_disabled", &env, "orders", "0")
		})
	}
}

func TestTerminalDropWithDLQOnIsNotLogged(t *testing.T) {
	logs := captureLogs(t)
	_, body := dropEnvelope(t, "urn:bq:orders:unmapped")
	rec := &queueRecordingTransport{
		InMemoryTransport: babelqueue.NewInMemoryTransport(),
		next:              &babelqueue.ReceivedMessage{Body: body, Queue: "orders"},
	}
	app := babelqueue.NewApp(rec, babelqueue.WithUnknownURNStrategy(babelqueue.StrategyDeadLetter), babelqueue.WithDeadLetter(true))
	drainOnce(t, app, 1)
	if len(rec.queues) != 1 || rec.queues[0] != "orders.dlq" || rec.acks != 1 {
		t.Fatalf("published %v acks %d, want one DLQ record and an ack", rec.queues, rec.acks)
	}
	if w := logs.warnings(); len(w) != 0 {
		t.Fatalf("warnings = %+v, want none: the message was preserved", w)
	}
}

func TestTerminalDropExplicitDeleteIsNotWarned(t *testing.T) {
	logs := captureLogs(t)
	_, body := dropEnvelope(t, "urn:bq:orders:unmapped")
	rec := &queueRecordingTransport{
		InMemoryTransport: babelqueue.NewInMemoryTransport(),
		next:              &babelqueue.ReceivedMessage{Body: body, Queue: "orders"},
	}
	app := babelqueue.NewApp(rec, babelqueue.WithUnknownURNStrategy(babelqueue.StrategyDelete))
	drainOnce(t, app, 1)
	if rec.acks != 1 {
		t.Fatalf("acks = %d, want 1", rec.acks)
	}
	if w := logs.warnings(); len(w) != 0 {
		t.Fatalf("warnings = %+v, want none: delete is the operator's explicit drop", w)
	}
}

// A poison body with dead-lettering off takes the bounded retry and ends in a drop ("exhausted":
// a poison body on a bounded retry path); under the dead_letter strategy it is dropped at once.
func TestTerminalDropPoisonBodyDLQOff(t *testing.T) {
	cases := []struct {
		name       string
		opts       []babelqueue.AppOption
		wantReason string
		wantAtt    string
	}{
		{"fail, bounded retry then drop", []babelqueue.AppOption{babelqueue.WithMaxAttempts(3)}, "exhausted", "3"},
		{"release takes the bounded fail path", []babelqueue.AppOption{babelqueue.WithMaxAttempts(2), babelqueue.WithUnknownURNStrategy(babelqueue.StrategyRelease)}, "exhausted", "2"},
		{"dead_letter strategy drops at once", []babelqueue.AppOption{babelqueue.WithUnknownURNStrategy(babelqueue.StrategyDeadLetter)}, "dead_letter_disabled", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLogs(t)
			tr := babelqueue.NewInMemoryTransport()
			app := babelqueue.NewApp(tr, append([]babelqueue.AppOption{babelqueue.WithDefaultQueue("orders")}, tc.opts...)...)
			if err := tr.Publish(context.Background(), "orders", "not json at all"); err != nil {
				t.Fatal(err)
			}
			drainOnce(t, app, 0)
			if tr.Size("orders") != 0 || tr.Size("orders.dlq") != 0 {
				t.Fatalf("orders=%d dlq=%d, want both empty", tr.Size("orders"), tr.Size("orders.dlq"))
			}
			// A body that is not an envelope has no meta.id / trace_id: both fields are empty.
			requireOneDrop(t, logs, tc.wantReason, nil, "orders", tc.wantAtt)
		})
	}
}

// A version-gated delivery on a transport without a native settle: fail, release and dead_letter with
// dead-lettering off all end in an ack with the dead_letter_disabled warning (the body is never
// decoded, so meta_id and trace_id are empty and attempts is omitted); delete stays silent.
func TestTerminalDropVersionGatedDLQOff(t *testing.T) {
	const gateRoute = "babelqueue:unsupported-schema-version:2"
	for _, strategy := range []string{babelqueue.StrategyFail, babelqueue.StrategyRelease, babelqueue.StrategyDeadLetter, babelqueue.StrategyDelete} {
		t.Run(strategy, func(t *testing.T) {
			logs := captureLogs(t)
			rec := &queueRecordingTransport{
				InMemoryTransport: babelqueue.NewInMemoryTransport(),
				next:              &babelqueue.ReceivedMessage{Body: `{"not":"decoded"}`, Queue: "orders", RouteURN: gateRoute},
			}
			app := babelqueue.NewApp(rec, babelqueue.WithUnknownURNStrategy(strategy))
			drainOnce(t, app, 1)
			if rec.acks != 1 || len(rec.queues) != 0 {
				t.Fatalf("acks = %d published = %v, want one ack and no write", rec.acks, rec.queues)
			}
			if strategy == babelqueue.StrategyDelete {
				if w := logs.warnings(); len(w) != 0 {
					t.Fatalf("warnings = %+v, want none for an explicit delete", w)
				}
				return
			}
			requireOneDrop(t, logs, "dead_letter_disabled", nil, "orders", "")
		})
	}
}

// The log line carries the five fields as structured attributes, so a text handler renders
// key=value pairs (what a conformance runner matches as `reason=<value>`).
func TestTerminalDropRendersKeyValuePairs(t *testing.T) {
	var sb strings.Builder
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&sb, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })

	env, body := dropEnvelope(t, "urn:bq:orders:unmapped")
	rec := &queueRecordingTransport{
		InMemoryTransport: babelqueue.NewInMemoryTransport(),
		next:              &babelqueue.ReceivedMessage{Body: body, Queue: "orders"},
	}
	app := babelqueue.NewApp(rec, babelqueue.WithUnknownURNStrategy(babelqueue.StrategyDeadLetter))
	drainOnce(t, app, 1)
	out := sb.String()
	for _, want := range []string{"level=WARN", "reason=dead_letter_disabled", "meta_id=" + env.Meta.ID, "trace_id=" + env.TraceID, "queue=orders", "attempts=0"} {
		if !strings.Contains(out, want) {
			t.Errorf("log %q does not contain %q", out, want)
		}
	}
}

// ---- Fix turn: a broker that owns the fate of an exhausted message keeps it (ADR-0044 decision 5) ----

// asbShape is the Azure Service Bus transport's capabilities: NativeSettler, the NativeDeadLetterSettler
// variant (an explicit DeadLetter) and Rewinder (Abandon).
type asbShape struct {
	*nativeSettleTransport
	rewinds      int
	variantCalls int
}

func (a *asbShape) Rewind(context.Context, *babelqueue.ReceivedMessage) error {
	a.rewinds++
	return nil
}

func (a *asbShape) SettleNativeDeadLetter(context.Context, *babelqueue.ReceivedMessage, string, string) (bool, error) {
	a.variantCalls++
	return true, nil
}

// rewindOnly is a transport with Rewinder but no native mechanism (Kafka, Pulsar, ...).
type rewindOnly struct {
	*queueRecordingTransport
	rewinds int
}

func (r *rewindOnly) Rewind(context.Context, *babelqueue.ReceivedMessage) error {
	r.rewinds++
	return nil
}

func atTheCap(t *testing.T, urn string) *babelqueue.ReceivedMessage {
	t.Helper()
	_, body := dropEnvelope(t, urn)
	// The broker's own delivery count is the floor of attempts: the third delivery of max 3.
	return &babelqueue.ReceivedMessage{Body: body, Queue: "orders", DeliveryCount: 3}
}

func nativeTransport(m *babelqueue.ReceivedMessage) *nativeSettleTransport {
	return &nativeSettleTransport{InMemoryTransport: babelqueue.NewInMemoryTransport(), next: m}
}

// A native transport with the DLQ off (SQS shape: SettleNative does nothing): an exhausted handler
// failure and an unknown URN under fail are neither acknowledged (no DeleteMessage) nor written
// anywhere; the broker's visibility expiry and RedrivePolicy take over. One warning, not a terminal drop.
func TestExhaustionOnABrokerOwnedTransportIsLeftToTheBroker(t *testing.T) {
	cases := []struct {
		name       string
		urn        string
		handle     bool
		wantReason string
	}{
		{"handler failure", "urn:bq:orders:created", true, "exhausted"},
		{"unknown URN under fail", "urn:bq:orders:unmapped", false, "unknown_urn"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLogs(t)
			tr := nativeTransport(atTheCap(t, tc.urn))
			app := babelqueue.NewApp(tr, babelqueue.WithMaxAttempts(3))
			if tc.handle {
				app.Handle(tc.urn, failingHandlerForDrop)
			}
			drainOnce(t, app, 1)

			if tr.acks != 0 {
				t.Fatalf("acks = %d: the message must not be deleted, the broker owns it", tr.acks)
			}
			if len(tr.queues) != 0 {
				t.Fatalf("re-published to %v: nothing may be written", tr.queues)
			}
			if len(tr.natives) != 1 || tr.natives[0] != tc.wantReason {
				t.Fatalf("native settles = %v, want exactly [%s]", tr.natives, tc.wantReason)
			}
			w := logs.warnings()
			if len(w) != 1 || w[0].attrs["reason"] != tc.wantReason {
				t.Fatalf("warnings = %+v, want exactly one with reason %s", w, tc.wantReason)
			}
			if strings.Contains(w[0].msg, "terminal drop") {
				t.Fatalf("log %q calls a broker-owned path a terminal drop", w[0].msg)
			}
		})
	}
}

// Below the cap the retry is unchanged on a native transport (a re-publish, then an ack of the original).
func TestRetryBelowTheCapOnANativeTransportIsUnchanged(t *testing.T) {
	logs := captureLogs(t)
	_, body := dropEnvelope(t, "urn:bq:orders:created")
	tr := nativeTransport(&babelqueue.ReceivedMessage{Body: body, Queue: "orders"})
	app := babelqueue.NewApp(tr, babelqueue.WithMaxAttempts(3))
	app.Handle("urn:bq:orders:created", failingHandlerForDrop)
	drainOnce(t, app, 1)
	if tr.acks != 1 || len(tr.queues) != 1 || tr.queues[0] != "orders" || len(tr.natives) != 0 {
		t.Fatalf("acks %d published %v natives %v, want a re-publish to orders and one ack", tr.acks, tr.queues, tr.natives)
	}
	if w := logs.warnings(); len(w) != 0 {
		t.Fatalf("warnings = %+v, want none for a retry", w)
	}
}

// Azure Service Bus shape: Abandon (Rewind), never the explicit DeadLetter of SettleNative: the
// broker's MaxDeliveryCount moves the message to $DeadLetterQueue by itself.
func TestExhaustionOnServiceBusShapeAbandonsInsteadOfDeadLettering(t *testing.T) {
	for _, tc := range []struct {
		name, urn string
		handle    bool
	}{{"handler failure", "urn:bq:orders:created", true}, {"unknown URN under fail", "urn:bq:orders:unmapped", false}} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLogs(t)
			tr := &asbShape{nativeSettleTransport: nativeTransport(atTheCap(t, tc.urn))}
			var observed []babelqueue.DeadLetterEvent
			app := babelqueue.NewApp(tr, babelqueue.WithMaxAttempts(3), babelqueue.WithRewindPause(0),
				babelqueue.WithDeadLetterObserver(func(_ context.Context, e babelqueue.DeadLetterEvent) { observed = append(observed, e) }))
			if tc.handle {
				app.Handle(tc.urn, failingHandlerForDrop)
			}
			drainOnce(t, app, 1)

			if tr.rewinds != 1 {
				t.Fatalf("rewinds (Abandon) = %d, want 1", tr.rewinds)
			}
			if tr.variantCalls != 0 || len(tr.natives) != 0 {
				t.Fatalf("explicit native dead-letter used: variant %d, SettleNative %v; the broker must dead-letter at MaxDeliveryCount", tr.variantCalls, tr.natives)
			}
			if tr.acks != 0 || len(tr.queues) != 0 || len(observed) != 0 {
				t.Fatalf("acks %d published %v observed %v, want none", tr.acks, tr.queues, observed)
			}
			if w := logs.warnings(); len(w) != 1 {
				t.Fatalf("warnings = %+v, want exactly one", w)
			}
		})
	}
}

// Only a native mechanism keeps the message: a transport that can merely rewind (Kafka, Pulsar, ...)
// still ends in an acknowledged, logged terminal drop.
func TestExhaustionWithoutANativeMechanismStillDropsWithWarning(t *testing.T) {
	logs := captureLogs(t)
	env, body := dropEnvelope(t, "urn:bq:orders:created")
	tr := &rewindOnly{queueRecordingTransport: &queueRecordingTransport{
		InMemoryTransport: babelqueue.NewInMemoryTransport(),
		next:              &babelqueue.ReceivedMessage{Body: body, Queue: "orders", DeliveryCount: 3},
	}}
	app := babelqueue.NewApp(tr, babelqueue.WithMaxAttempts(3), babelqueue.WithRewindPause(0))
	app.Handle("urn:bq:orders:created", failingHandlerForDrop)
	drainOnce(t, app, 1)
	if tr.acks != 1 || tr.rewinds != 0 {
		t.Fatalf("acks %d rewinds %d, want an ack and no rewind", tr.acks, tr.rewinds)
	}
	requireOneDrop(t, logs, "exhausted", &env, "orders", "3")
}

// With dead-lettering on the DLQ record is written as before; the native path is for DLQ off only.
func TestExhaustionWithDLQOnOnANativeTransportDeadLetters(t *testing.T) {
	_, body := dropEnvelope(t, "urn:bq:orders:created")
	tr := nativeTransport(&babelqueue.ReceivedMessage{Body: body, Queue: "orders", DeliveryCount: 3})
	app := babelqueue.NewApp(tr, babelqueue.WithMaxAttempts(3), babelqueue.WithDeadLetter(true))
	app.Handle("urn:bq:orders:created", failingHandlerForDrop)
	drainOnce(t, app, 1)
	if len(tr.queues) != 1 || tr.queues[0] != "orders.dlq" || tr.acks != 1 || len(tr.natives) != 0 {
		t.Fatalf("published %v acks %d natives %v, want one orders.dlq record and an ack", tr.queues, tr.acks, tr.natives)
	}
}

// The dead_letter strategy with the DLQ off is an explicit terminal drop even on a native transport
// (broker-bindings 3.5: DeleteMessage plus one warning, never a write).
func TestDeadLetterStrategyOnANativeTransportIsStillALoggedDrop(t *testing.T) {
	logs := captureLogs(t)
	env, body := dropEnvelope(t, "urn:bq:orders:unmapped")
	tr := nativeTransport(&babelqueue.ReceivedMessage{Body: body, Queue: "orders"})
	app := babelqueue.NewApp(tr, babelqueue.WithUnknownURNStrategy(babelqueue.StrategyDeadLetter))
	drainOnce(t, app, 1)
	if tr.acks != 1 || len(tr.natives) != 0 || len(tr.queues) != 0 {
		t.Fatalf("acks %d natives %v published %v, want an ack only", tr.acks, tr.natives, tr.queues)
	}
	requireOneDrop(t, logs, "dead_letter_disabled", &env, "orders", "0")
}

func failingHandlerForDrop(context.Context, babelqueue.Envelope) error { return errors.New("boom") }

// ADR-0044 decision 2: attempts is the counted value when known, otherwise omitted. An undecodable
// body under the dead_letter strategy has no counter unless the broker supplies a delivery count.
func TestTerminalDropAttemptsIsOmittedWhenUnknown(t *testing.T) {
	cases := []struct {
		name  string
		msg   *babelqueue.ReceivedMessage
		wantA string
	}{
		{"undecodable body, no delivery count", &babelqueue.ReceivedMessage{Body: "not json at all", Queue: "orders"}, ""},
		{"undecodable body, broker delivery count 3", &babelqueue.ReceivedMessage{Body: "not json at all", Queue: "orders", DeliveryCount: 3}, "2"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLogs(t)
			rec := &queueRecordingTransport{InMemoryTransport: babelqueue.NewInMemoryTransport(), next: tc.msg}
			app := babelqueue.NewApp(rec, babelqueue.WithUnknownURNStrategy(babelqueue.StrategyDeadLetter))
			drainOnce(t, app, 1)
			if rec.acks != 1 || len(rec.queues) != 0 {
				t.Fatalf("acks %d published %v, want an ack and no write", rec.acks, rec.queues)
			}
			requireOneDrop(t, logs, "dead_letter_disabled", nil, "orders", tc.wantA)
		})
	}
}
