package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	babelqueue "github.com/babelqueue/babelqueue-go"
	kafkago "github.com/segmentio/kafka-go"
)

// Broker-bindings.md section 6.5 "No tiers - bounded retry in place" (ADR-0044 decision 3): without
// retry tiers a failing handler is retried by redelivering the SAME uncommitted record in this
// process, never by re-publishing it to the work topic; at the max-tries cap the DLQ record is
// written and then the offset committed, or, with no DLQ, the offset is committed and one warning
// with reason "exhausted" is logged.

type warnLog struct {
	mu   sync.Mutex
	recs []string
}

func (w *warnLog) Enabled(context.Context, slog.Level) bool { return true }
func (w *warnLog) WithAttrs([]slog.Attr) slog.Handler       { return w }
func (w *warnLog) WithGroup(string) slog.Handler            { return w }
func (w *warnLog) Handle(_ context.Context, r slog.Record) error {
	if r.Level < slog.LevelWarn {
		return nil
	}
	var b strings.Builder
	b.WriteString(r.Message)
	r.Attrs(func(a slog.Attr) bool { b.WriteString(" " + a.Key + "=" + a.Value.String()); return true })
	w.mu.Lock()
	w.recs = append(w.recs, b.String())
	w.mu.Unlock()
	return nil
}

func captureWarnings(t *testing.T) *warnLog {
	t.Helper()
	w := &warnLog{}
	prev := slog.Default()
	slog.SetDefault(slog.New(w))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return w
}

func inPlaceTransport(t *testing.T, log *offsetLog, w Writer, opts ...Option) *Transport {
	t.Helper()
	tr, err := New(append([]Option{WithWriter(w), WithReaderFactory(func(string) Reader { return log.newReader() }),
		WithMaxWaitTime(20 * time.Millisecond)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	return tr
}

func record(t *testing.T, offset int64, attempts int, hdrs ...kafkago.Header) kafkago.Message {
	t.Helper()
	return kafkago.Message{Topic: "orders", Partition: 0, Offset: offset, Value: []byte(sampleBody(t, attempts)), Headers: hdrs}
}

func drainAll(t *testing.T, app *babelqueue.App) {
	t.Helper()
	if _, err := app.Drain(context.Background(), "orders", 0); err != nil {
		t.Fatal(err)
	}
}

func dlqAttempts(t *testing.T, m kafkago.Message) (reason string, attempts int) {
	t.Helper()
	var rec struct {
		DeadLetter struct {
			Reason   string `json:"reason"`
			Attempts int    `json:"attempts"`
		} `json:"dead_letter"`
	}
	if err := json.Unmarshal(m.Value, &rec); err != nil {
		t.Fatalf("DLQ record is not JSON: %v", err)
	}
	return rec.DeadLetter.Reason, rec.DeadLetter.Attempts
}

// A handler that always fails: three deliveries of the one record, a single DLQ write with
// dead_letter.attempts = 3, the commit only after it, and nothing ever written to the work topic.
func TestNoTiersHandlerFailureRetriesInPlaceThenDeadLetters(t *testing.T) {
	log := &offsetLog{records: []kafkago.Message{record(t, 0, 0), record(t, 1, 0)}}
	w := &dlqWriter{}
	tr := inPlaceTransport(t, log, w)
	calls := 0
	app := babelqueue.NewApp(tr, babelqueue.WithMaxAttempts(3), babelqueue.WithDeadLetter(true), babelqueue.WithRewindPause(0))
	app.Handle(urn, func(context.Context, babelqueue.Envelope) error {
		calls++
		if calls <= 3 {
			return errors.New("boom") // the first record fails every delivery; the second succeeds
		}
		return nil
	})
	drainAll(t, app)

	if calls != 4 {
		t.Fatalf("handler ran %d times, want 3 deliveries of record 0 and 1 of record 1", calls)
	}
	if len(w.sent) != 1 || w.sent[0].Topic != "orders.dlq" {
		t.Fatalf("writes = %+v, want exactly one record on orders.dlq and none on the work topic", w.sent)
	}
	if reason, attempts := dlqAttempts(t, w.sent[0]); reason != "failed" || attempts != 3 {
		t.Fatalf("DLQ reason %q attempts %d, want failed / 3", reason, attempts)
	}
	if got := log.fetched; len(got) != 2 || got[0] != 0 || got[1] != 1 {
		t.Fatalf("fetched offsets = %v, want [0 1]: the retries are redeliveries, not new fetches", got)
	}
	if got := log.commits; len(got) != 2 || got[0] != 0 || got[1] != 1 {
		t.Fatalf("commits = %v, want offset 0 once (after the DLQ write) then offset 1", got)
	}
	if log.closed != 0 {
		t.Fatalf("the reader was closed %d times: an in-place retry needs no rebalance", log.closed)
	}
}

// Without a DLQ the cap ends in a commit and exactly one warning (reason=exhausted); nothing is written.
func TestNoTiersHandlerFailureWithoutDLQCommitsAndLogsExhausted(t *testing.T) {
	warns := captureWarnings(t)
	log := &offsetLog{records: []kafkago.Message{record(t, 0, 0)}}
	w := &dlqWriter{}
	tr := inPlaceTransport(t, log, w)
	calls := 0
	app := babelqueue.NewApp(tr, babelqueue.WithMaxAttempts(3), babelqueue.WithRewindPause(0))
	app.Handle(urn, func(context.Context, babelqueue.Envelope) error { calls++; return errors.New("boom") })
	drainAll(t, app)

	if calls != 3 || len(w.sent) != 0 {
		t.Fatalf("calls = %d writes = %+v, want 3 deliveries and no write", calls, w.sent)
	}
	if len(log.commits) != 1 || log.commits[0] != 0 {
		t.Fatalf("commits = %v, want [0]", log.commits)
	}
	if len(warns.recs) != 1 || !strings.Contains(warns.recs[0], "reason=exhausted") || !strings.Contains(warns.recs[0], "queue=orders") ||
		!strings.Contains(warns.recs[0], "attempts=3") {
		t.Fatalf("warnings = %q, want exactly one with reason=exhausted, queue=orders, attempts=3", warns.recs)
	}
}

// An unknown URN under fail is bounded the same way (reason unknown_urn), and never stalls the partition.
func TestNoTiersUnknownURNFailIsBoundedInPlace(t *testing.T) {
	warns := captureWarnings(t)
	log := &offsetLog{records: []kafkago.Message{record(t, 0, 0), record(t, 1, 0)}}
	w := &dlqWriter{}
	tr := inPlaceTransport(t, log, w)
	app := babelqueue.NewApp(tr, babelqueue.WithMaxAttempts(3), babelqueue.WithRewindPause(0)) // no handler: unknown URN
	drainAll(t, app)
	if len(w.sent) != 0 {
		t.Fatalf("writes = %+v, want none", w.sent)
	}
	if len(log.commits) != 2 {
		t.Fatalf("commits = %v, want both records committed (the partition advanced)", log.commits)
	}
	if len(warns.recs) != 2 || !strings.Contains(warns.recs[0], "reason=unknown_urn") {
		t.Fatalf("warnings = %q, want two unknown_urn drops", warns.recs)
	}
}

// A transient failure: the second delivery succeeds, the offset is committed, nothing is written.
func TestNoTiersTransientFailureRecoversInPlace(t *testing.T) {
	log := &offsetLog{records: []kafkago.Message{record(t, 0, 0)}}
	w := &dlqWriter{}
	tr := inPlaceTransport(t, log, w)
	calls := 0
	app := babelqueue.NewApp(tr, babelqueue.WithMaxAttempts(3), babelqueue.WithDeadLetter(true), babelqueue.WithRewindPause(0))
	app.Handle(urn, func(context.Context, babelqueue.Envelope) error {
		calls++
		if calls == 1 {
			return errors.New("transient")
		}
		return nil
	})
	drainAll(t, app)
	if calls != 2 || len(w.sent) != 0 || len(log.commits) != 1 {
		t.Fatalf("calls %d writes %v commits %v, want 2 calls, no write, one commit", calls, w.sent, log.commits)
	}
	if len(tr.deliveries) != 0 || len(tr.pending) != 0 {
		t.Fatalf("delivery table %v / pending %v not cleaned after the commit", tr.deliveries, tr.pending)
	}
}

// The count is at least the attempts the record already carries plus one: a record carrying
// bq-attempts 2 reaches the cap of 3 at its first failure here.
func TestNoTiersCountStartsAtTheAttemptsTheRecordCarries(t *testing.T) {
	rec := record(t, 0, 2, kafkago.Header{Key: "bq-attempts", Value: []byte("2")})
	log := &offsetLog{records: []kafkago.Message{rec}}
	w := &dlqWriter{}
	tr := inPlaceTransport(t, log, w)
	calls := 0
	app := babelqueue.NewApp(tr, babelqueue.WithMaxAttempts(3), babelqueue.WithDeadLetter(true), babelqueue.WithRewindPause(0))
	app.Handle(urn, func(context.Context, babelqueue.Envelope) error { calls++; return errors.New("boom") })
	drainAll(t, app)
	if calls != 1 || len(w.sent) != 1 {
		t.Fatalf("calls %d writes %v, want one delivery and one DLQ record", calls, w.sent)
	}
	if _, attempts := dlqAttempts(t, w.sent[0]); attempts != 3 {
		t.Fatalf("dead_letter.attempts = %d, want 3", attempts)
	}
}

// A failed DLQ write at the cap is not a handler failure: the record is rewound and not committed,
// and the redelivery does not inflate the count, so the eventual record still says attempts 3.
func TestNoTiersFailedDLQWriteIsNotCountedAndDoesNotCommit(t *testing.T) {
	log := &offsetLog{records: []kafkago.Message{record(t, 0, 0)}}
	w := &dlqWriter{failDLQ: true}
	tr := inPlaceTransport(t, log, w)
	app := babelqueue.NewApp(tr, babelqueue.WithMaxAttempts(3), babelqueue.WithDeadLetter(true), babelqueue.WithRewindPause(0))
	app.Handle(urn, func(context.Context, babelqueue.Envelope) error { return errors.New("boom") })

	if _, err := app.Drain(context.Background(), "orders", 5); err != nil { // 3 deliveries + 2 rewound redeliveries
		t.Fatal(err)
	}
	if len(log.commits) != 0 || len(w.sent) != 0 {
		t.Fatalf("commits %v writes %v: nothing may be committed or written while the DLQ is down", log.commits, w.sent)
	}
	if log.closed == 0 {
		t.Fatal("the record was not handed back (reader not rewound)")
	}
	w.failDLQ = false
	drainAll(t, app)
	if len(w.sent) != 1 || len(log.commits) != 1 || log.commits[0] != 0 {
		t.Fatalf("writes %v commits %v, want one DLQ record then the commit", w.sent, log.commits)
	}
	if _, attempts := dlqAttempts(t, w.sent[0]); attempts != 3 {
		t.Fatalf("dead_letter.attempts = %d, want 3: the failed writes are not handler failures", attempts)
	}
}

// With retry tiers configured the transport declines and the App keeps re-publishing.
func TestRetryTiersDeclineInPlaceRetry(t *testing.T) {
	log := &offsetLog{records: []kafkago.Message{record(t, 0, 0)}}
	tr := inPlaceTransport(t, log, &dlqWriter{}, WithRetryTiers(5*time.Second))
	msg, err := tr.Pop(context.Background(), "orders", 0)
	if err != nil || msg == nil {
		t.Fatalf("Pop = %v, %v", msg, err)
	}
	handled, err := tr.RetryInPlace(context.Background(), msg, msg.Body, 0)
	if handled || err != nil {
		t.Fatalf("RetryInPlace = %v, %v; want it declined with retry tiers", handled, err)
	}
	if msg.DeliveryCount != 1 {
		t.Fatalf("DeliveryCount = %d, want 1 on the first delivery", msg.DeliveryCount)
	}
}
