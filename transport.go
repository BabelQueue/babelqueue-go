package babelqueue

import (
	"context"
	"sync"
	"time"
)

// ReceivedMessage is a message reserved from a queue, plus a transport-internal
// handle the transport uses to acknowledge it.
type ReceivedMessage struct {
	Body   string
	Queue  string
	Handle any
	// Headers are out-of-band transport headers a [HeaderPublisher] carried with the
	// message (e.g. the bq-replay-bypass marker). Nil for transports that don't surface
	// them; reads are nil-safe.
	Headers map[string]string
	// DeliveryCount is the broker's native delivery count for this reservation
	// (1 on the first delivery), or 0 when the transport does not track one. The
	// [App] treats DeliveryCount−1 as a floor for the envelope's attempts, so the
	// WithMaxAttempts bound and dead-lettering still hold when a message is released
	// in place and its body cannot carry the counter (e.g. it does not decode).
	DeliveryCount int
	// RouteURN is an optional routing override: when non-empty the [App] looks the
	// handler up by this URN instead of the decoded body's URN. A transport whose
	// broker carries the URN out of band (e.g. the Pulsar bq-job property) fills it so
	// routing follows the property while the body is left untouched — the handler,
	// retries and the dead-letter record all keep the producer's original body.
	// Empty means "route on the body URN" (the default for every other transport).
	RouteURN string
	// Poison is set by a transport that has classified this delivery as poison itself (the
	// Redis zset layout's reserve script, broker-bindings §1.1: a head that does not decode or
	// whose attempts is not a number comes back as {job, job}). The [App] then never runs a
	// handler or a retry for it: it writes Body, unchanged, to the dead-letter queue and
	// settles the reservation, under every configuration (WithDeadLetter and the
	// unknown-URN strategy do not apply). False for every other delivery.
	Poison bool
}

// Transport is the minimal broker contract the [App] runtime talks to: publish a
// raw (already-encoded) body, reserve the next message, and acknowledge it. The
// runtime is broker-agnostic — implement this to back it with any broker. The
// github.com/babelqueue/babelqueue-go/redis and .../amqp modules provide Redis and
// RabbitMQ implementations; [InMemoryTransport] backs tests and local runs.
type Transport interface {
	// Publish appends an already-encoded envelope to queue.
	Publish(ctx context.Context, queue, body string) error
	// Pop reserves the next message from queue, blocking up to timeout. It returns
	// (nil, nil) when no message arrives before the timeout.
	Pop(ctx context.Context, queue string, timeout time.Duration) (*ReceivedMessage, error)
	// Ack acknowledges (removes) a previously reserved message.
	Ack(ctx context.Context, msg *ReceivedMessage) error
}

// HeaderPublisher is an optional [Transport] capability: publish a body together with
// out-of-band transport headers (e.g. the replay-bypass marker), for brokers that carry
// per-message metadata. A transport that does not implement it simply does not propagate
// headers — callers fall back to plain Publish (ADR-0027).
type HeaderPublisher interface {
	PublishWithHeaders(ctx context.Context, queue, body string, headers map[string]string) error
}

// RoutedPublisher is an optional [Transport] capability: re-publish a body while keeping
// the routing identity the broker's own routing property carried on the original delivery
// (see [ReceivedMessage.RouteURN]). The [App] uses it for its retry and unknown-URN release
// re-publishes when the received message was routed on a URN that differs from its body, so
// a routing-property mismatch does not flip to the body URN on the next attempt (contract
// §5.2/§5.7). routeURN is non-empty; a transport that does not implement this falls back to
// plain Publish.
type RoutedPublisher interface {
	PublishRouted(ctx context.Context, queue, body, routeURN string) error
}

// KeyedRepublisher is an optional [Transport] capability: re-publish a body on behalf of a
// message the transport itself reserved, carrying whatever native per-message metadata the
// broker attaches that the plain [Transport.Publish] cannot express — for Kafka, the record key
// (contract §6.5). The [App] uses it for every re-publish it makes from a received message
// (retry, unknown-URN release fallback, dead-letter writes). from is the received message the
// republish stands in for, never nil. An implementation that also routes on
// [ReceivedMessage.RouteURN] (see [RoutedPublisher]) must honour that itself. A transport that
// does not implement this falls back to [RoutedPublisher] / plain Publish, so the metadata is
// simply not carried.
type KeyedRepublisher interface {
	PublishFrom(ctx context.Context, queue, body string, from *ReceivedMessage) error
}

// HeaderRepublisher is an optional [Transport] capability: re-publish a body on behalf of a message
// the transport itself reserved AND attach out-of-band transport headers, keeping everything a
// [KeyedRepublisher] / [RoutedPublisher] keeps (Kafka: the record key, contract §6.5; Pulsar: the
// routing and version-gate properties, §5.2/§5.7). It is [HeaderPublisher.PublishWithHeaders] that
// does not forget the delivery it stands in for. [Redrive] uses it, in preference to a bare
// PublishWithHeaders, to stamp the bq-replay-bypass marker (ADR-0027) without losing that metadata.
// from is the reserved message, non-nil. A transport that does not implement it falls back to
// [HeaderPublisher], which carries the headers but not the per-delivery metadata. Purely additive:
// no existing interface changes.
type HeaderRepublisher interface {
	PublishFromWithHeaders(ctx context.Context, queue, body string, from *ReceivedMessage, headers map[string]string) error
}

// publishKeepingRoute publishes body to queue, carrying routeURN when it is non-empty and t
// implements [RoutedPublisher]; otherwise it is a plain Publish. Shared by the App's re-publishes
// (retry, release, dead-letter) and by [Redrive].
func publishKeepingRoute(ctx context.Context, t Transport, queue, body, routeURN string) error {
	if routeURN != "" {
		if rp, ok := t.(RoutedPublisher); ok {
			return rp.PublishRouted(ctx, queue, body, routeURN)
		}
	}
	return t.Publish(ctx, queue, body)
}

// Releaser is an optional [Transport] capability: return a reserved message to its
// queue in place, to be redelivered after delay, instead of re-publishing a copy and
// acknowledging the original. Brokers whose contract binding mandates an in-place
// release (e.g. SQS §3: ChangeMessageVisibility on the receipt handle, with the
// broker's receive count as the authoritative attempt counter) implement it. When
// Release returns [ErrReleaseUnsupported] the [App] falls back to re-publish + ack;
// any other error leaves the message reserved (not acked), so the broker redelivers
// it once its reservation lapses.
type Releaser interface {
	Release(ctx context.Context, msg *ReceivedMessage, delay time.Duration) error
}

// InPlaceRetrier is an optional [Transport] capability: retry a failed delivery where it is,
// without re-publishing it to its queue. The [App] asks it, before [Releaser], for a handler
// failure and for an unknown URN under [StrategyFail] while the attempts are below the cap
// (WithMaxAttempts). next is the body re-encoded with attempts + 1, as a re-publish would carry it;
// delay is the retry delay the App computed from its backoff settings (0 = none).
//
// handled reports whether the transport took the retry: true means msg stays unacknowledged and
// the transport redelivers it (Kafka: the record is read again, its offset not committed, with an
// in-process delivery count in [ReceivedMessage.DeliveryCount], broker-bindings §6.5 "No tiers";
// Redis default layout: the reservation is re-armed with the body counted and a new deadline of
// floor(now) + delay, or the lease when there is no delay, §1.7). false (and a nil error) means "not for this configuration" (Kafka with retry
// tiers, the Redis Laravel layout): the App then continues with [Releaser] or a re-publish + ack.
// [ErrReleaseUnsupported] is treated like false; any other error leaves the message unsettled,
// handed back to the broker like a failed re-publish. It never deletes or acknowledges msg.
type InPlaceRetrier interface {
	RetryInPlace(ctx context.Context, msg *ReceivedMessage, next string, delay time.Duration) (handled bool, err error)
}

// DeadLetterer is an optional [Transport] capability: write body to dlqQueue and settle msg
// (the equivalent of an ack) in one gated step. A transport whose acknowledgement is only valid
// for the consumer that still owns the reservation (Redis: the deadline-member gate of
// broker-bindings §1.7) implements it so a consumer whose reservation expired writes nothing —
// the new owner of the message handles it — instead of producing a duplicate in the dead-letter
// queue. When it returns nil the message is settled and the [App] does not ack it again; any
// error leaves the message unsettled (handed back to the broker).
type DeadLetterer interface {
	DeadLetter(ctx context.Context, msg *ReceivedMessage, dlqQueue, body string) error
}

// Rewinder is an optional [Transport] capability: hand an unacknowledged reserved message back to
// the broker so it is redelivered, and make sure nothing the consumer acknowledges afterwards can
// move past it. The [App] uses it when a message could not be dead-lettered (a version-gated
// delivery, an undecodable body, or a message whose retries are exhausted) and must not be
// lost: for an offset-committing broker (Kafka, where a commit is cumulative) it rewinds the
// consumer to the message's offset; for a lock-based broker it releases or abandons the lock.
// A DLQ redrive also calls it when it aborts after a publish failure: msg is then already restored
// and acknowledged, and the call stands for the rest of the drained batch, which was popped but
// never processed. That batch-wide meaning holds for an offset-committing broker (Kafka); on a
// lock-based broker (Artemis, Azure Service Bus, Pulsar) the call only touches the message it is
// given (already acknowledged, so a no-op) and the rest of the batch returns when its lock or
// ack timeout lapses. An implementation must rewind to what is committed, never past it, so an
// acknowledged message is not redelivered.
// A transport whose unacknowledged messages already come back on their own (SQS visibility timeout) need not implement it. It must never delete or acknowledge the message,
// and must not alter its body or attempt counters.
type Rewinder interface {
	Rewind(ctx context.Context, msg *ReceivedMessage) error
}

// NativeSettler is an optional [Transport] capability: leave a delivery the App can neither
// process nor safely drop to the broker's own mechanism, without acknowledging or deleting it
// and without re-publishing or retrying it. The [App] uses it, in place of an acknowledgement,
// for a version-gated delivery (broker-bindings §5.7 rule 3) and for a poison body (error-handling
// §7) when dead-lettering is off and the unknown-URN strategy is neither [StrategyDelete] nor a
// writable [StrategyDeadLetter] (ADR-0037 decisions 1 and 2). SQS implements it as "do nothing":
// no DeleteMessage, so visibility expiry redelivers the message and the queue's RedrivePolicy
// (maxReceiveCount) moves it to the native DLQ. Azure Service Bus implements it with an explicit
// native DeadLetter(reason, description) into $DeadLetterQueue. reason and description say why
// (e.g. "unsupported schema version", "poison"); the body is never altered. A transport that does
// not implement it keeps the previous settle (ack and drop), so the behaviour is decided by what
// the transport offers, never by its name.
type NativeSettler interface {
	SettleNative(ctx context.Context, msg *ReceivedMessage, reason, description string) error
}

// DeadLetterNamer is an optional [Transport] capability: the name of the BabelQueue dead-letter
// queue for a source queue, for a broker whose queue-name rules the runtime-wide "<queue><suffix>"
// shape cannot satisfy. The [App] asks it whenever [WithDeadLetterQueue] was not set, passing the
// suffix set with [WithDeadLetterSuffix], or "" when none was set. Amazon SQS implements it (a queue
// name cannot contain a dot and a FIFO name must end in ".fifo"): the default is "<queue>-dlq", FIFO
// "<queue>-dlq.fifo", and an explicit suffix is placed before ".fifo" too ("orders.fifo" + "-x" ->
// "orders-x.fifo"), never after it (ADR-0037 decision 7). A transport without it keeps
// "<queue><suffix>" with the default ".dlq".
type DeadLetterNamer interface {
	DeadLetterQueueName(queue, suffix string) string
}

// InMemoryTransport is an in-process [Transport] for tests and broker-free local
// runs. It is safe for concurrent use. Pop returns immediately (it does not block
// for the timeout) — when the queue is empty it returns (nil, nil).
type inMemoryMessage struct {
	body    string
	headers map[string]string
}

type InMemoryTransport struct {
	mu     sync.Mutex
	queues map[string][]inMemoryMessage
}

// NewInMemoryTransport returns an empty in-process transport.
func NewInMemoryTransport() *InMemoryTransport {
	return &InMemoryTransport{queues: make(map[string][]inMemoryMessage)}
}

// Publish appends body to the in-memory queue.
func (t *InMemoryTransport) Publish(_ context.Context, queue, body string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.queues[queue] = append(t.queues[queue], inMemoryMessage{body: body})
	return nil
}

// PublishWithHeaders appends body plus out-of-band headers ([HeaderPublisher]).
func (t *InMemoryTransport) PublishWithHeaders(_ context.Context, queue, body string, headers map[string]string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.queues[queue] = append(t.queues[queue], inMemoryMessage{body: body, headers: headers})
	return nil
}

// Pop removes and returns the head of queue, or (nil, nil) when it is empty.
func (t *InMemoryTransport) Pop(_ context.Context, queue string, _ time.Duration) (*ReceivedMessage, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	q := t.queues[queue]
	if len(q) == 0 {
		return nil, nil
	}
	m := q[0]
	t.queues[queue] = q[1:]
	return &ReceivedMessage{Body: m.body, Queue: queue, Headers: m.headers}, nil
}

// Ack is a no-op: Pop already removed the message.
func (t *InMemoryTransport) Ack(_ context.Context, _ *ReceivedMessage) error { return nil }

// Size reports how many messages are pending on queue (test helper).
func (t *InMemoryTransport) Size(queue string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.queues[queue])
}
