package redis

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	babelqueue "github.com/babelqueue/babelqueue-go"
)

// Default (legacy) layout, broker-bindings.md section 1.7 "A failed handler: counted and delayed":
// a handler failure or an unknown URN under fail below the max-tries cap is counted (attempts + 1)
// and delayed (the reservation is re-armed with a new deadline floor(now) + delay), so a transient
// failure cannot use up its max-tries within milliseconds. These tests drive the REAL App over the
// real transport with a pinned clock, against a live Redis.

const retryBody = `{"job":"urn:bq:orders:created","trace_id":"7b3f9c2a-e41d-4f88-9b2a-1c0d5e6f7a8b","data":{"id":1},` +
	`"meta":{"id":"f1e2d3c4-b5a6-4789-90ab-cdef01234567","queue":"orders","lang":"go","schema_version":1,"created_at":1},"attempts":0}`

type clockedApp struct {
	f     *liveFixture
	tr    *Transport
	app   *babelqueue.App
	clock float64
	calls int
}

func newClockedApp(t *testing.T, opts []Option, appOpts ...babelqueue.AppOption) *clockedApp {
	t.Helper()
	f := newLive(t)
	c := &clockedApp{f: f, clock: 1000}
	c.tr = f.transport(opts...)
	c.tr.nowFn = func() float64 { return c.clock }
	all := append([]babelqueue.AppOption{babelqueue.WithDefaultQueue(f.queue), babelqueue.WithMaxAttempts(3),
		babelqueue.WithPollTimeout(50 * time.Millisecond)}, appOpts...)
	c.app = babelqueue.NewApp(c.tr, all...)
	c.app.Handle("urn:bq:orders:created", func(context.Context, babelqueue.Envelope) error {
		c.calls++
		return errors.New("boom")
	})
	if err := c.tr.Publish(f.ctx, f.queue, retryBody); err != nil {
		t.Fatal(err)
	}
	return c
}

func (c *clockedApp) drainOne(t *testing.T) int {
	t.Helper()
	n, err := c.app.Drain(c.f.ctx, c.f.queue, 1)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func (c *clockedApp) deadlineScores(t *testing.T) []float64 {
	t.Helper()
	zs, err := c.f.c.ZRangeWithScores(c.f.ctx, c.f.queue+":processing:deadlines", 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	var out []float64
	for _, z := range zs {
		out = append(out, z.Score)
	}
	return out
}

func (c *clockedApp) llen(t *testing.T, key string) int64 {
	t.Helper()
	n, err := c.f.c.LLen(c.f.ctx, key).Result()
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// A failed handler below the cap is neither handed back at once nor lost: the item stays reserved
// with attempts + 1 and a deadline floor(now) + retry_after; it returns to the ready list only when
// that deadline passes.
func TestLegacyHandlerFailureBelowCapIsCountedAndDelayedByTheLease(t *testing.T) {
	c := newClockedApp(t, []Option{WithRetryAfter(90 * time.Second)})
	if c.drainOne(t) != 1 || c.calls != 1 {
		t.Fatalf("calls = %d, want the handler to run once", c.calls)
	}
	if got := c.llen(t, c.f.queue); got != 0 {
		t.Fatalf("ready = %d right after the failure, want 0 (the retry is delayed)", got)
	}
	if got := c.llen(t, c.f.queue+":processing"); got != 1 {
		t.Fatalf("processing = %d, want the retained item", got)
	}
	if got := c.deadlineScores(t); len(got) != 1 || got[0] != 1090 {
		t.Fatalf("deadline scores = %v, want [floor(1000)+90 = 1090]", got)
	}
	// Not yet due: a second Drain finds nothing (the sweep runs before every reserve).
	c.clock = 1089
	if c.drainOne(t) != 0 || c.calls != 1 {
		t.Fatalf("the retry ran before its lease passed (calls %d)", c.calls)
	}
	c.clock = 1090
	if c.drainOne(t) != 1 || c.calls != 2 {
		t.Fatalf("calls = %d, want the retry once the lease passed", c.calls)
	}
	// The body carried attempts + 1 on the second delivery: it is now the second failure.
	items, _ := c.f.c.LRange(c.f.ctx, c.f.queue+":processing", 0, -1).Result()
	if len(items) != 1 || !strings.Contains(items[0], `"attempts":2`) {
		t.Fatalf("processing = %q, want the item with attempts 2", items)
	}
}

// With the DLQ off the cap is reached after three deliveries that are a lease apart, not
// milliseconds apart; the third ends in the terminal drop (the item and its deadline are gone).
func TestLegacyRetriesUseTheLeaseUntilTheCap(t *testing.T) {
	c := newClockedApp(t, []Option{WithRetryAfter(30 * time.Second)})
	for i, now := range []float64{1000, 1030, 1060} {
		c.clock = now
		if c.drainOne(t) != 1 || c.calls != i+1 {
			t.Fatalf("delivery %d at %v: calls = %d", i+1, now, c.calls)
		}
		if i < 2 {
			c.clock = now + 29 // still inside the lease
			if c.drainOne(t) != 0 || c.calls != i+1 {
				t.Fatalf("a retry ran inside its lease after delivery %d", i+1)
			}
		}
	}
	if c.llen(t, c.f.queue) != 0 || c.llen(t, c.f.queue+":processing") != 0 || len(c.deadlineScores(t)) != 0 {
		t.Fatal("the exhausted item was not dropped: ready/processing/deadlines must all be empty")
	}
}

// A backoff the App computes is the retry delay; it wins over the lease.
func TestLegacyRetryBackoffOverridesTheLease(t *testing.T) {
	c := newClockedApp(t, []Option{WithRetryAfter(90 * time.Second)}, babelqueue.WithRetryBackoff(7*time.Second))
	c.drainOne(t)
	if got := c.deadlineScores(t); len(got) != 1 || got[0] != 1007 {
		t.Fatalf("deadline scores = %v, want [floor(1000)+7 = 1007] (backoff, not the 90 s lease)", got)
	}
	if c.llen(t, c.f.queue) != 0 {
		t.Fatal("the retry went back to the ready list at once")
	}
}

// retry_after null and no backoff: nothing would ever return a re-armed item, so it is counted and
// goes back to the ready list at once, in the same gate.
func TestLegacyNullRetryAfterWithoutBackoffRequeuesCounted(t *testing.T) {
	c := newClockedApp(t, []Option{WithoutRetryAfter()})
	c.drainOne(t)
	ready, _ := c.f.c.LRange(c.f.ctx, c.f.queue, 0, -1).Result()
	if len(ready) != 1 || !strings.Contains(ready[0], `"attempts":1`) {
		t.Fatalf("ready = %q, want one copy with attempts 1", ready)
	}
	if c.llen(t, c.f.queue+":processing") != 0 || len(c.deadlineScores(t)) != 0 {
		t.Fatal("the reservation was not released")
	}
}

// retry_after 0 is "no delay" as well: no backoff, nothing to wait for, so the item is released at
// once, counted, in the same gate - not re-armed with a deadline of floor(now).
func TestLegacyZeroRetryAfterWithoutBackoffRequeuesCounted(t *testing.T) {
	c := newClockedApp(t, []Option{WithRetryAfter(0)})
	c.drainOne(t)
	ready, _ := c.f.c.LRange(c.f.ctx, c.f.queue, 0, -1).Result()
	if len(ready) != 1 || !strings.Contains(ready[0], `"attempts":1`) {
		t.Fatalf("ready = %q, want one copy with attempts 1", ready)
	}
	if c.llen(t, c.f.queue+":processing") != 0 || len(c.deadlineScores(t)) != 0 {
		t.Fatalf("processing = %d, deadlines = %v: the item was re-armed instead of released",
			c.llen(t, c.f.queue+":processing"), c.deadlineScores(t))
	}
}

// A backoff still wins over a zero lease.
func TestLegacyZeroRetryAfterWithBackoffUsesTheBackoff(t *testing.T) {
	c := newClockedApp(t, []Option{WithRetryAfter(0)}, babelqueue.WithRetryBackoff(6*time.Second))
	c.drainOne(t)
	if got := c.deadlineScores(t); len(got) != 1 || got[0] != 1006 {
		t.Fatalf("deadline scores = %v, want [1006]", got)
	}
}

// An unknown URN under fail below the cap takes the same delayed, counted path.
func TestLegacyUnknownURNFailBelowCapIsDelayed(t *testing.T) {
	f := newLive(t)
	tr := f.transport(WithRetryAfter(20 * time.Second))
	clock := 500.0
	tr.nowFn = func() float64 { return clock }
	app := babelqueue.NewApp(tr, babelqueue.WithDefaultQueue(f.queue), babelqueue.WithMaxAttempts(3),
		babelqueue.WithPollTimeout(50*time.Millisecond))
	if err := tr.Publish(f.ctx, f.queue, retryBody); err != nil {
		t.Fatal(err)
	}
	if n, err := app.Drain(f.ctx, f.queue, 1); err != nil || n != 1 {
		t.Fatalf("Drain = %d, %v", n, err)
	}
	if n, _ := f.c.LLen(f.ctx, f.queue).Result(); n != 0 {
		t.Fatalf("ready = %d, want 0", n)
	}
	zs, _ := f.c.ZRangeWithScores(f.ctx, f.queue+":processing:deadlines", 0, -1).Result()
	if len(zs) != 1 || zs[0].Score != 520 {
		t.Fatalf("deadlines = %+v, want one scored 520", zs)
	}
}

// A consumer whose reservation expired (and was swept or re-reserved) re-arms nothing.
func TestLegacyRetryInPlaceIsGatedForALateConsumer(t *testing.T) {
	f := newLive(t)
	a, b, first, second := legacyLate(t, f)
	handled, err := a.RetryInPlace(f.ctx, first, strings.Replace(sweepBody, `"attempts": 2`, `"attempts": 3`, 1), 0)
	if err != nil || !handled {
		t.Fatalf("late RetryInPlace = %v, %v; want handled with no effect", handled, err)
	}
	if n, _ := f.c.LLen(f.ctx, f.queue+":processing").Result(); n != 1 {
		t.Fatalf("processing = %d, want B's copy intact", n)
	}
	items, _ := f.c.LRange(f.ctx, f.queue+":processing", 0, -1).Result()
	if items[0] != sweepBody {
		t.Fatalf("B's item changed: %q", items[0])
	}
	if len(*f.warns) == 0 || !strings.Contains((*f.warns)[0], "reservation expired") {
		t.Fatalf("warnings = %v, want the reservation-expired warning", *f.warns)
	}
	// The owner's re-arm works.
	if handled, err := b.RetryInPlace(f.ctx, second, strings.Replace(sweepBody, `"attempts": 2`, `"attempts": 3`, 1), 4*time.Second); err != nil || !handled {
		t.Fatalf("owner RetryInPlace = %v, %v", handled, err)
	}
}

// The Laravel (zset) layout declines: its delayed set serves the release delay.
func TestZsetLayoutDeclinesInPlaceRetry(t *testing.T) {
	f := newLive(t)
	tr := f.transport(WithLaravelLayout(""))
	if err := tr.Publish(f.ctx, f.queue, retryBody); err != nil {
		t.Fatal(err)
	}
	msg, err := tr.reserveOnce(f.ctx, f.queue, 1000)
	if err != nil || msg == nil {
		t.Fatalf("reserve: %v %v", msg, err)
	}
	if handled, err := tr.RetryInPlace(f.ctx, msg, retryBody, 0); handled || err != nil {
		t.Fatalf("RetryInPlace = %v, %v; want it declined", handled, err)
	}
}

// An explicit release with delay 0 stays an immediate, counted move to the ready list (conformance
// legacy_release_gate).
func TestLegacyExplicitReleaseWithoutDelayIsImmediate(t *testing.T) {
	f := newLive(t)
	tr := f.transport(WithRetryAfter(60 * time.Second))
	if err := tr.Publish(f.ctx, f.queue, retryBody); err != nil {
		t.Fatal(err)
	}
	msg, err := tr.reserveOnce(f.ctx, f.queue, 1000)
	if err != nil || msg == nil {
		t.Fatalf("reserve: %v %v", msg, err)
	}
	if err := tr.releaseAt(f.ctx, msg, 0, 1000); err != nil {
		t.Fatal(err)
	}
	if n, _ := f.c.LLen(f.ctx, f.queue).Result(); n != 1 {
		t.Fatalf("ready = %d, want 1", n)
	}
}
