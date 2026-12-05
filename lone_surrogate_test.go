package babelqueue_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	babelqueue "github.com/babelqueue/babelqueue-go"
)

// ADR-0045 (X-30): a \uXXXX surrogate escape that is not part of a valid pair, in ANY JSON string
// (a member name included), makes the body poison. encoding/json would have replaced it with U+FFFD
// without a word. The cross-SDK rows run in TestConformanceIdentityVerdict; these lock the scanner's
// edges and the App routing.

// wrap puts s, written as JSON text, in an envelope whose position is chosen by the case.
func surrogateBodies(s string) map[string]string {
	const head = `{"job":"urn:bq:orders:created","trace_id":"7b3f9c2a-e41d-4f88-9b2a-1c0d5e6f7a8b",`
	const meta = `"meta":{"id":"f1e2d3c4-b5a6-4789-90ab-cdef01234567","queue":"orders","lang":"go","schema_version":1,"created_at":1}`
	return map[string]string{
		"data value":     head + `"data":{"a":"` + s + `"},` + meta + `,"attempts":0}`,
		"data name":      head + `"data":{"` + s + `":1},` + meta + `,"attempts":0}`,
		"nested array":   head + `"data":{"a":[{"b":["` + s + `"]}]},` + meta + `,"attempts":0}`,
		"trace id":       `{"job":"urn:bq:orders:created","trace_id":"` + s + `","data":{},` + meta + `,"attempts":0}`,
		"meta id":        head + `"data":{},"meta":{"id":"` + s + `","schema_version":1},"attempts":0}`,
		"unknown member": head + `"data":{},` + meta + `,"attempts":0,"x":"` + s + `"}`,
		"unknown name":   head + `"data":{},` + meta + `,"attempts":0,"` + s + `":1}`,
		"job":            `{"job":"` + s + `","trace_id":"t","data":{},` + meta + `,"attempts":0}`,
	}
}

// esc renders surrogate (or any) code units as JSON escape text, one backslash-u escape per unit.
// The source of this file never spells an escape out, so no tool or editor can fold it into the
// character it stands for: the scanner is exercised on real escape text.
func esc(units ...string) string {
	var b strings.Builder
	for _, u := range units {
		b.WriteString(`\` + "u" + u)
	}
	return b.String()
}

func TestEscHelperProducesEscapeText(t *testing.T) {
	if got := esc("d83d", "de00"); len(got) != 12 || got[0] != '\\' || got[1] != 'u' || got[6] != '\\' {
		t.Fatalf("esc produced %q, want two six-byte escapes", got)
	}
}

func TestDecodeLoneSurrogateEscapeIsPoison(t *testing.T) {
	lone := map[string]string{
		"lone high":                  esc("d800"),
		"lone high upper hex":        esc("D800"),
		"lone high max":              esc("dbff"),
		"lone low":                   esc("dc00"),
		"lone low max upper":         esc("DFFF"),
		"high then non-low escape":   esc("d800", "0041"),
		"high then literal":          esc("d800") + "A",
		"high then high":             esc("d800", "d800"),
		"reversed pair":              esc("de00", "d83d"),
		"high at the end":            "x" + esc("d83d"),
		"pair then lone high":        esc("d83d", "de00", "d800"),
		"pair then lone low":         esc("d83d", "de00", "de00"),
		"lone low then pair":         esc("dc00", "d83d", "de00"),
		"high then escaped solidus":  esc("d800") + `\/`,
		"escaped quote first":        `\"` + esc("d800"),
		"valid pair then upper lone": esc("D83D", "DE00", "D800"),
	}
	for name, s := range lone {
		for pos, body := range surrogateBodies(s) {
			t.Run(name+" in "+pos, func(t *testing.T) {
				if !json.Valid([]byte(body)) {
					t.Fatalf("test body is not valid JSON: %s", body)
				}
				if strings.Count(body, `\`+"u") == 0 {
					t.Fatalf("test body carries no escape text: %s", body)
				}
				if env, err := babelqueue.Decode([]byte(body)); err == nil {
					t.Fatalf("Decode accepted a lone surrogate (job %q)", env.URN())
				}
				var e babelqueue.Envelope
				if err := json.Unmarshal([]byte(body), &e); err == nil {
					t.Fatal("json.Unmarshal into Envelope accepted a lone surrogate")
				}
			})
		}
	}
}

func TestDecodeValidSurrogateTextIsOK(t *testing.T) {
	ok := map[string]struct {
		text    string
		escaped bool // the body must carry escape text (not a decoded character)
	}{
		"valid pair":                  {esc("d83d", "de00"), true},
		"valid pair upper hex":        {esc("D83D", "DE00"), true},
		"valid pair mixed case":       {esc("D83d", "De00"), true},
		"first and last pair":         {esc("d800", "dc00", "dbff", "dfff"), true},
		"two pairs in a row":          {esc("d83d", "de00", "d83d", "de01"), true},
		"pair between letters":        {"a" + esc("d83d", "de00") + "b", true},
		"escaped backslash":           {`\\` + "ud800", true},
		"escaped backslash then pair": {`\\` + esc("d83d", "de00"), true},
		"boundary below":              {esc("d7ff"), true},
		"boundary above":              {esc("e000"), true},
		"boundary pair":               {esc("d7ff", "e000"), true},
		"raw non-BMP":                 {string(rune(0x1F600)), false},
		"plain escapes":               {`\n\t\"\\\/` + esc("0041"), true},
	}
	for name, c := range ok {
		for pos, body := range surrogateBodies(c.text) {
			if pos == "job" || pos == "trace id" {
				continue // the value is the identity itself; the verdict is what is under test
			}
			t.Run(name+" in "+pos, func(t *testing.T) {
				if c.escaped && !strings.Contains(body, `\`) {
					t.Fatalf("test body carries no escape text: %s", body)
				}
				env, err := babelqueue.Decode([]byte(body))
				if err != nil {
					t.Fatalf("Decode rejected a valid body: %v\n%s", err, body)
				}
				if env.URN() != "urn:bq:orders:created" {
					t.Fatalf("URN = %q", env.URN())
				}
			})
		}
	}
}

// A body without any backslash costs no scan and is unaffected; a backslash outside any string
// cannot occur in valid JSON, and invalid JSON keeps its syntax error.
func TestDecodeSyntaxErrorWinsOverSurrogateScan(t *testing.T) {
	if _, err := babelqueue.Decode([]byte(`{"job":"urn:x","data":{"a":"\ud800"`)); err == nil {
		t.Fatal("truncated body decoded")
	}
}

// App routing: the body never reaches a handler and takes the poison route.
func TestAppLoneSurrogateBodyTakesThePoisonRoute(t *testing.T) {
	body := surrogateBodies(esc("d800"))["data value"]

	t.Run("dead-lettering on: ADR-0035 wrapper record, byte for byte in raw", func(t *testing.T) {
		rec := &queueRecordingTransport{
			InMemoryTransport: babelqueue.NewInMemoryTransport(),
			next:              &babelqueue.ReceivedMessage{Body: body, Queue: "orders"},
		}
		app := babelqueue.NewApp(rec, babelqueue.WithDeadLetter(true))
		handled := 0
		app.Handle("urn:bq:orders:created", func(context.Context, babelqueue.Envelope) error { handled++; return nil })
		drainOnce(t, app, 1)
		if handled != 0 {
			t.Fatalf("handler ran %d times for a lone-surrogate body", handled)
		}
		if len(rec.queues) != 1 || rec.queues[0] != "orders.dlq" || rec.acks != 1 {
			t.Fatalf("published %v acks %d, want one orders.dlq record and an ack", rec.queues, rec.acks)
		}
		var dl struct {
			Raw        string `json:"raw"`
			DeadLetter struct {
				Reason string `json:"reason"`
			} `json:"dead_letter"`
		}
		if err := json.Unmarshal([]byte(rec.bodies[0]), &dl); err != nil {
			t.Fatalf("DLQ record is not valid JSON: %v\n%s", err, rec.bodies[0])
		}
		if dl.Raw != body || dl.DeadLetter.Reason != "poison" {
			t.Fatalf("record = %s, want the body wrapped as raw with reason poison", rec.bodies[0])
		}
		if strings.Contains(rec.bodies[0], "�") {
			t.Fatalf("record carries U+FFFD: %s", rec.bodies[0])
		}
	})

	t.Run("dead-lettering off: no handler, bounded retry, then a logged drop", func(t *testing.T) {
		logs := captureLogs(t)
		tr := babelqueue.NewInMemoryTransport()
		app := babelqueue.NewApp(tr, babelqueue.WithDefaultQueue("orders"), babelqueue.WithMaxAttempts(2))
		handled := 0
		app.Handle("urn:bq:orders:created", func(context.Context, babelqueue.Envelope) error { handled++; return nil })
		if err := tr.Publish(context.Background(), "orders", body); err != nil {
			t.Fatal(err)
		}
		drainOnce(t, app, 0)
		if handled != 0 {
			t.Fatalf("handler ran %d times for a lone-surrogate body", handled)
		}
		requireOneDrop(t, logs, "exhausted", nil, "orders", "2")
	})
}
