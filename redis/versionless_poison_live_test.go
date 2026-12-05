package redis

import (
	"context"
	"encoding/json"
	"testing"

	babelqueue "github.com/babelqueue/babelqueue-go"
)

// These tests are live (Redis required; skipped locally, enforced in CI with BQ_REQUIRE_REDIS=1).

// error-handling.md §7 / message-envelope.md §8 rule 2: a Redis body with no `meta`, or a
// `meta.schema_version` that is missing, null or unsupported, is poison. Through a real App over a
// live Redis it is dead-lettered raw (ADR-0035 record, reason "poison") on the first delivery in
// every configuration - the DLQ off included - and the handler registered for its URN never runs.
func TestVersionlessBodyIsDeadLetteredAsPoisonOnLiveRedis(t *testing.T) {
	const head = `{"job":"urn:bq:orders:created","trace_id":"7b3f9c2a","data":{"order_id":1042}`
	bodies := map[string]string{
		"schema_version 2":    head + `,"meta":{"id":"i","queue":"orders","lang":"php","schema_version":2,"created_at":1},"attempts":0}`,
		"schema_version gone": head + `,"meta":{"id":"i","queue":"orders","lang":"php","created_at":1},"attempts":0}`,
		"schema_version null": head + `,"meta":{"id":"i","queue":"orders","lang":"php","schema_version":null,"created_at":1},"attempts":0}`,
		"meta missing":        head + `,"attempts":0}`,
	}
	layouts := map[string][]Option{
		"default layout": nil,
		"laravel layout": {WithLaravelLayout("")},
	}
	configs := map[string][]babelqueue.AppOption{
		"dead-letter off (default)": nil,
		"dead-letter on":            {babelqueue.WithDeadLetter(true)},
		"strategy delete":           {babelqueue.WithUnknownURNStrategy(babelqueue.StrategyDelete)},
	}
	for layoutName, layoutOpts := range layouts {
		for configName, appOpts := range configs {
			for bodyName, body := range bodies {
				t.Run(layoutName+"/"+configName+"/"+bodyName, func(t *testing.T) {
					f := newLive(t)
					tr := f.transport(layoutOpts...)
					if err := tr.Publish(f.ctx, f.queue, body); err != nil {
						t.Fatal(err)
					}
					app := babelqueue.NewApp(tr, append([]babelqueue.AppOption{babelqueue.WithDefaultQueue(f.queue)}, appOpts...)...)
					handled := 0
					app.Handle("urn:bq:orders:created", func(_ context.Context, _ babelqueue.Envelope) error { handled++; return nil })

					processed, err := app.Drain(f.ctx, f.queue, 5)
					if err != nil {
						t.Fatal(err)
					}
					if processed != 1 {
						t.Fatalf("processed %d messages, want exactly 1 (no retry)", processed)
					}
					if handled != 0 {
						t.Fatalf("handler ran %d times for a body without a supported meta.schema_version", handled)
					}

					dlqKey := f.queue + ".dlq"
					if layoutName == "laravel layout" {
						dlqKey = tr.Keys(f.queue + ".dlq").Ready
					}
					dlq, err := f.c.LRange(f.ctx, dlqKey, 0, -1).Result()
					if err != nil {
						t.Fatal(err)
					}
					if len(dlq) != 1 {
						t.Fatalf("dlq = %q, want exactly one poison record", dlq)
					}
					var rec struct {
						Job        string `json:"job"`
						DeadLetter struct {
							Reason        string `json:"reason"`
							OriginalQueue string `json:"original_queue"`
						} `json:"dead_letter"`
					}
					if err := json.Unmarshal([]byte(dlq[0]), &rec); err != nil {
						t.Fatalf("dlq record %q is not JSON: %v", dlq[0], err)
					}
					if rec.DeadLetter.Reason != "poison" || rec.DeadLetter.OriginalQueue != f.queue || rec.Job != "urn:bq:orders:created" {
						t.Fatalf("record %s: reason %q, original_queue %q, job %q; want a spliced poison record of %q",
							dlq[0], rec.DeadLetter.Reason, rec.DeadLetter.OriginalQueue, rec.Job, f.queue)
					}

					// Nothing is left behind in any source key (the reservation was settled).
					k := tr.Keys(f.queue)
					for _, key := range []string{f.queue, f.queue + ":processing", f.queue + ":processing:deadlines", k.Ready, k.Delayed, k.Reserved} {
						if key == dlqKey {
							continue
						}
						if n, _ := f.c.Exists(f.ctx, key).Result(); n != 0 {
							t.Errorf("key %q still exists after the poison body was dead-lettered", key)
						}
					}
				})
			}
		}
	}
}
