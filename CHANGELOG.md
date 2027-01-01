# Changelog

All notable changes to `babelqueue-go` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
The envelope wire format is versioned separately by `meta.schema_version`
(currently **1**) — see the contract at [babelqueue.com](https://babelqueue.com).

## [Unreleased]

## [sqs 1.14.2] - 2027-01-02

PATCH. No source, public API or wire change; the envelope stays at `schema_version: 1`.

### Changed

- `sqs`: AWS SDK for Go v2 requirements raised: `aws-sdk-go-v2` v1.51.0 to v1.51.4, `config` v1.34.1 to v1.34.3 and
  `service/sqs` v1.55.1 to v1.55.5. Indirect requirements follow, including `smithy-go` v1.31.0 to v1.33.1.

## [pulsar 1.6.1] - 2027-01-01

PATCH. No source, public API or wire change; the envelope stays at `schema_version: 1`.

### Security

- `pulsar`: indirect requirement `golang.org/x/text` raised from v0.37.0 to v0.39.0, which fixes an infinite loop on
  invalid input (GHSA-jpjm-c3r5-q96r).

### Changed

- `pulsar`: other indirect requirements raised: `go-jose/v4` v4.1.4 to v4.1.6, `klauspost/compress` v1.18.5 to v1.20.2
  and `golang.org/x/mod` v0.35.0 to v0.37.0.

## [1.23.1, amqp 1.3.1, asynq 1.1.1, idempotency-postgres 1.1.1, idempotency-redis 1.1.1, kafka 1.8.1, machinery 1.2.1, redis 1.7.1, sqs 1.14.1] - 2026-12-29

PATCH. No source, public API or wire change; the envelope stays at `schema_version: 1`.

### Changed

- Metadata only: the README introductions of the core and of the listed modules use the canonical BabelQueue wording.
  Dependency updates already on `main` ship with the module tags.
- Vendored conformance suite bumped to 1.14.0 (`redis_layout.pcall_poison` now pins `notify: 0`, the token a poison pop
  consumes; new block `redis_layout.legacy_retry_delay`, ADR-0044 decision 6). The Redis conformance runner executes the new
  `retry` op: it runs the real `App` over the real transport below the cap with the clock pinned and asserts the counted,
  re-armed (or released at once) item with `processing_json`, `ready_json` and the `raw_json` of a `deadlines` entry. The two
  rows with a positive `release_delay` are reported `skip` citing ADR-0044 (the Go handler-failure path has no explicit
  failure delay; its delay is the retry backoff). No runtime change: the SDK already behaved as the new rows pin.
  `BQ_CONFORMANCE_VERSION` is `1.14.0` in `ci.yml` and `release.yml`.

## [sqs 1.14.0] - 2026-12-19

### Changed

- `sqs`: AWS SDK for Go v2 requirements raised: `aws-sdk-go-v2` v1.47.1 to v1.51.0, `config` v1.33.6 to v1.34.1 and
  `service/sqs` v1.52.1 to v1.55.1. No source or wire change (`schema_version` stays 1).

## [1.23.0, kafka 1.8.0, redis 1.7.0] - 2026-12-05

### Changed

- **`kafka` 1.8.0 and `redis` 1.7.0 require core v1.23.0**, so a module-only upgrade also picks up the lone-surrogate
  poison check and the DLQ-disabled terminal drop (ADR-0044, ADR-0045).
- **`App`: a message the runtime gives up on while dead-lettering is off is a logged terminal drop, and the
  `dead_letter` strategy never writes while it is off (ADR-0044, X-29).** Retries exhausted, an unknown URN under
  `StrategyFail` that used up its attempts, an unknown URN under `StrategyDeadLetter`, and a version-gated or poison
  delivery that no native mechanism owns are acknowledged as before, but now with exactly one `log/slog` **warning**
  carrying `reason` (`exhausted` | `unknown_urn` | `dead_letter_disabled`), `meta_id`, `trace_id`, `queue` and, when known,
  `attempts` (empty `meta_id` / `trace_id` for a body that is not an envelope; `attempts` omitted when there is no
  counter, e.g. an undecodable body with no broker delivery count). A poison body on the bounded retry path is reported
  as `exhausted`. `StrategyDelete` stays the operator's silent explicit drop. The `DeadLetterObserver` is not notified for
  a drop.
- **A broker-owned transport keeps an exhausted message (ADR-0044 decision 5; broker-bindings 3.5 and 4.5).** With
  dead-lettering off, on a transport with the `NativeSettler` capability (`sqs`, `azureservicebus`) a message whose retries
  are exhausted, or whose unknown URN under `StrategyFail` used up its attempts, is no longer acknowledged (SQS
  `DeleteMessage`) and is not a terminal drop: SQS is left alone (visibility expiry, then `RedrivePolicy`), Service Bus is
  abandoned (`Rewinder`; never the explicit `DeadLetter` of `SettleNative`), so `MaxDeliveryCount` takes over. One
  `left to the broker's native mechanism` warning per delivery carries `reason` `exhausted` or `unknown_urn`. This corrects
  the behaviour of earlier releases, which deleted the message on SQS after the last attempt; operators who relied on that
  need a `RedrivePolicy` (or `WithDeadLetter(true)`). Every other transport still ends in a logged terminal drop.
  `StrategyDeadLetter` with dead-lettering off stays an acknowledged, logged drop on SQS too (broker-bindings 3.5).

- Vendored conformance suite bumped to 1.13.0 (`identity_verdict` lone-surrogate rows, `pulsar_exhaustion` and
  `version_gate_*` drop rows, `redis_layout.dlq_disabled` / `legacy_dlq_disabled`). The Redis conformance runner executes
  the new `terminal` step: it runs the real `App` over the real transport with dead-lettering off and asserts exactly one
  warning with the expected `reason`, `meta.id`, `trace_id` and queue. `BQ_CONFORMANCE_VERSION` is `1.13.0` in `ci.yml`
  and `release.yml`; until the conformance release `v1.13.0` is published the `fetch.sh --check` step cannot pass.

- **New optional transport capability `InPlaceRetrier` (core), implemented by `kafka` and `redis`.** For a handler failure
  or an unknown URN under `StrategyFail` below the cap, `App` first offers the transport the retry
  (`RetryInPlace(ctx, msg, next, delay)`), before `Releaser` and before a re-publish; a transport that declines (handled
  `false`) or returns `ErrReleaseUnsupported` keeps the previous path, so no existing transport changes unless it opts in.
- **`kafka`: without retry tiers a failing handler is retried in place, never re-published (broker-bindings 6.5 "No tiers",
  ADR-0044).** The old behaviour re-published the record to the work topic with `attempts + 1`, which the contract forbids.
  Now the offset is not committed and the same record is handed out again by `Pop` (no consumer-group rebalance) with an
  in-process delivery count in `ReceivedMessage.DeliveryCount` (per partition and offset, the first delivery included; the
  `App` takes the larger of it and the attempts the record already carries, so the cap counts both). At `WithMaxAttempts`
  the DLQ record is written (`reason: failed`, `dead_letter.attempts` = the counted value) and then the offset committed;
  with dead-lettering off the offset is committed and one `reason=exhausted` warning is logged (an unknown URN under
  `fail` ends the same way with `reason=unknown_urn`, so the partition never stalls). A failed DLQ write is not a handler
  failure: the record is rewound without adding to the count. The count is process-local (a restart starts the record at
  one again). `bq-attempts` and the body are not changed, nothing is written to the work topic. With `WithRetryTiers`
  configured the transport declines and the App keeps its re-publish. `StrategyRelease` is unchanged.
- **`redis` (default `:processing` layout): a failed handler below the cap is counted and delayed (broker-bindings 1.7,
  ADR-0044 decision 6).** It used to be moved back to the ready list at once with `attempts + 1`, so a transient failure used
  up `WithMaxAttempts` within milliseconds. The reservation is now re-armed behind the deadline-member gate: the body with
  `attempts + 1` replaces the `:processing` item and the deadline member is rewritten with the score `floor(now) + delay`,
  where `delay` is the retry backoff (`WithRetryBackoff`) when set and the `retry_after` lease otherwise, so with defaults
  a retry waits `retry_after` (90 s); the sweep returns it to the ready list when the deadline passes. With
  `WithoutRetryAfter` (null) or `WithRetryAfter(0)` and no backoff there is no delay to wait out, so it goes back to the ready list at once, counted. An explicit
  `Release` with a delay now re-arms the same way (it used to ignore the delay), and `Release` with delay 0 still returns
  the item at once (`legacy_release_gate`). The Laravel layout is unchanged (its delayed set serves the release delay).
  Upgrade note: tests or workers that relied on an immediate redelivery of a failed legacy item now wait for the lease.
- The transport modules need `babelqueue-go` >= 1.23.0 in their `go.mod` for the `InPlaceRetrier` capability to be called.

**Upgrade note (a MINOR).** `WithUnknownURNStrategy(StrategyDeadLetter)` used to write the DLQ record even when
`WithDeadLetter` was off (the option was "the DLQ target stays writable"); it now **drops and logs**
(`reason=dead_letter_disabled`): set `WithDeadLetter(true)` to keep the record. The same holds for a poison body and for a
version-gated delivery under that strategy (the raw version-gate forward needs `WithDeadLetter(true)` too); on a transport with
the `NativeSettler` capability (SQS, Azure Service Bus) they are now left to the native mechanism like under `fail`.
Operators will see one warning per dropped message with the DLQ off.

The other transport modules (`amqp`, `sqs`, `azureservicebus`, `pulsar`, `artemis`) delegate every settle decision to
`App` and need no code change; they pick the behaviour up once their `go.mod` requires core 1.23.0 or later.

### Fixed

- **`Decode`: a lone surrogate escape makes the body poison (ADR-0045, X-30).** A `\uD800`-`\uDFFF` escape that is not part
  of a valid pair (a lone high or low, a high followed by anything but an escaped low, a reversed pair), in **any** JSON
  string (a member name included), now fails decode with an error instead of being turned into U+FFFD by `encoding/json`
  (the re-emitted body used to differ from the received one). The raw text is scanned before `encoding/json` sees it;
  `\\ud800` (an escaped backslash), the boundary code units `\ud7ff` / `\ue000` and valid pairs (either hex case) stay valid.
  The body takes the poison route (the ADR-0035 wrapper when dead-lettered). A body with no backslash costs one `memchr`.
  Behaviour change for a body no conformant producer emits; no wire or envelope change (`schema_version` stays 1).
- **`redis` (Laravel zset layout): the reserve script's poison branch now consumes the popped head's
  `queues:<q>:notify` token (broker-bindings §1.1).** A body cjson could not decode or re-encode used to leave one
  stray wake-up token behind; the other SDKs already consumed it. No wire change.

## [1.22.0, redis 1.6.0] - 2026-12-05

### Fixed

- **`App` and `redis`: a body with no `meta`, or whose `meta.schema_version` is missing, `null` or unsupported, is poison
  (error-handling.md section 7, message-envelope.md section 8 rule 2).** The runtime used to hand such a body to the
  handler registered for its URN (`schema_version: 2` included): it now checks the decoded version before the URN is
  looked up and takes the poison route, so no handler runs and a retry cannot change the verdict. The Redis transport
  classifies it the same way in both layouts (`isPoisonHead` for the Laravel zset layout, `legacyMessage` for the default
  `:processing` layout): it is flagged `Poison` and dead-lettered raw (ADR-0035 record, `reason: "poison"`) on the first
  delivery in every configuration, dead-lettering off included. A routing override (`RouteURN`) does not exempt a body
  from the check. No wire or envelope change (`schema_version` stays 1); the code now follows the contract.
  The DLQ record's `dead_letter.error` reads `unsupported meta.schema_version: <n>` (`missing or null` when the body
  carries no version).

**Upgrade note (a MINOR, like the identity-less poison change of redis 1.4.0).** A producer that emits bodies without a
supported `meta.schema_version` (non-conformant, but delivered before) is no longer handled. What happens to such a body
now depends on the transport and the configuration:

- **Redis:** dead-lettered raw to `<queue>.dlq` on the first delivery in every configuration (also with dead-lettering off
  or `on_unknown_urn: delete`).
- **Amazon SQS and Azure Service Bus** with dead-lettering off: left to the broker's native mechanism on the first delivery
  (`RedrivePolicy`; the native `$DeadLetterQueue` with the description `the body has no supported meta.schema_version`).
- **AMQP, Kafka, Pulsar, Artemis** with dead-lettering off: retried up to `WithMaxAttempts`, then **acknowledged and
  dropped** (the bounded poison path); with dead-lettering on it goes to the DLQ without a retry.
- `on_unknown_urn: delete` on any non-Redis transport: acknowledged and dropped.

### Changed

- Vendored conformance suite bumped to 1.12.0 (the `redis_layout` reserve cases `schema-version-2-is-poison`,
  `schema-version-missing-is-poison`, `schema-version-null-is-poison` and `meta-missing-is-poison`; the Redis
  processing-sweep fixture now carries a valid `meta`). The conformance runner derives a reserve step's `poison`
  outcome from the delivery's own `Poison` flag. `BQ_CONFORMANCE_VERSION` is `1.12.0` in `ci.yml` and `release.yml`
  (`fetch.sh` is unchanged, so `BQ_FETCH_SH_SHA256` stays).
- The Redis conformance runner asserts the `redis_layout.dlq_key` (zset) and `legacy_dlq_key` (legacy) blocks (ADR-0043): the default
  DLQ is `queues:<queue>.dlq` plus one `:notify` token in the zset layout and the bare `<queue>.dlq` without a notify list in the
  legacy one, asserted with literal keys. No transport change was needed.

## [1.21.0] - 2026-11-11

### Added

- **`schema`: payload-validator parity with the other SDKs (ADR-0024; conformance 1.10.0 `payload_schema_keywords`).**
  `type` may now be an array (`["string","null"]`; a value is valid when it matches any listed type, and
  `integer` accepts `1.0` and `1e2`); `const` / `enum` compare numbers by mathematical value (`1` = `1.0` = `1e0`),
  recursively in arrays and objects and across `int*` / `uint*` / `float*` / `json.Number`, while a boolean or a
  string never equals a number; `maxLength` is enforced in Unicode code points. A keyword outside the supported subset
  still never changes a verdict, but `schema.Parse` now reports one `schema.Warning{Pointer, Keyword}` per
  occurrence (read them with `Schema.Warnings()`; they are also logged with `slog.Warn`). Annotation keywords
  (`$schema`, `$id`, `title`, `description`, `examples`, `default`, `$comment`, `x-*`) never warn. No wire or
  envelope change (`schema_version` stays 1).

### Fixed

- `schema`: a non-finite `minLength` / `maxLength` (`NaN`, `±Inf`; only reachable from a hand-built map, never from
  JSON) is ignored; `int(NaN)` is implementation-defined and could reject every non-empty string. Matches the other SDKs.

### Changed

- Vendored conformance suite bumped to 1.10.0; the runner executes the new `payload_schema_keywords` section.

## [1.20.0, amqp 1.3.0, artemis 1.4.0, asynq 1.1.0, azureservicebus 1.5.0, idempotency-postgres 1.1.0, idempotency-redis 1.1.0, kafka 1.7.0, machinery 1.2.0, otel 0.5.0, pulsar 1.6.0, redis 1.5.0, sqs 1.13.0] - 2026-11-04

### Changed

- **Minimum Go version is now 1.26 for the core and every module; `/otel` builds against OpenTelemetry Go 1.47.0.**
  The `go` directive of the core and all 12 modules moved to 1.26 (`otel` carries `1.26.0`, the exact version
  OpenTelemetry Go 1.47.0 declares), and the CI test matrix is now Go 1.26 / 1.27. No public API or wire change.

## [1.19.0, kafka 1.6.0, pulsar 1.5.0, artemis 1.3.0, azureservicebus 1.4.0, otel 0.4.0] - 2026-11-01

### Added

- **W3C `traceparent` / `tracestate` carriage on the Kafka, Pulsar, Artemis and Azure Service Bus transports
  (`kafka`, `pulsar`, `artemis`, `azureservicebus`; ADR-0028, broker-bindings §3 to §7 "Trace context").** Each
  transport now implements `babelqueue.HeaderPublisher`, so `App.PublishWithHeaders` (and `Redrive` with
  `Bypass`) no longer drops the out-of-band headers. They ride on the broker's own metadata channel beside the
  contract projection: Kafka record headers, Pulsar message properties, and string application properties on
  Artemis (AMQP 1.0) and Azure Service Bus. The envelope and the wire body are byte-identical to a plain
  `Publish`; a `bq-` / `bq_` contract property always wins a key collision; blank keys and values are skipped.
  On the consume side the headers reach `ReceivedMessage.Headers` (and so `HeadersFromContext`, which the
  `otel` module's `WrapHandler` reads for cross-hop parent/child spans); the contract projection keys the
  transport reads itself are not surfaced, and a delivery with no out-of-band headers keeps `Headers` nil.
  - `kafka`: the retry path keeps the trace - `PublishRetry`, `PublishRetryForAttempt` and the App's retry
    re-publish onto the record's own topic forward `traceparent` / `tracestate`; the re-inject consumer already
    kept every header but `bq-delay` / `bq-original-topic`. A redrive or dead-letter write to another topic
    still copies no header.
  - `azureservicebus`: new optional `Transport.SettleNativeDeadLetter(ctx, msg, reason, description)
    (deadLettered bool, err error)` (ADR-0039 §5.1). It settles exactly like `SettleNative` (which now
    delegates to it) and reports `true` only when `DeadLetterMessage` was called and succeeded, `false` for the
    Abandon fallback, a foreign handle or an error. `SettleNative` is unchanged.
- **New optional core capability `HeaderRepublisher`** (`PublishFromWithHeaders(ctx, queue, body, from, headers)`),
  purely additive: a republish on behalf of a reserved message that also attaches out-of-band headers and keeps
  what `KeyedRepublisher` / `RoutedPublisher` keep. `Redrive{Bypass: true}` prefers it over a bare
  `HeaderPublisher.PublishWithHeaders`. `kafka` implements it (record key carried byte-for-byte, §6.5) and
  `pulsar` implements it (routing property and version-gate properties kept, §5.2/§5.7). Transports are
  discovered structurally; no existing interface changes.
- **Core: dead-letter observer (ADR-0039 §5.1).** New optional `WithDeadLetterObserver(fn)` with the types
  `DeadLetterObserver func(ctx, DeadLetterEvent)` and `DeadLetterEvent{Queue, DeadLetterQueue, Reason}`. The `App`
  calls it once per dead-letter it carried out, after the write is confirmed: from `App.deadLetterRaw` for every
  record written to the BabelQueue DLQ (an exhausted retry, an unknown URN under `dead_letter`, a poison body, a
  raw version-gated body), and from `App.settleNative` for a native dead-letter the SDK initiated. It is not
  called for a failed write, a failed native call, a native no-op (SQS), the broker's own dead-letter or a
  dropped message. A panic in the observer is recovered and logged and never changes how the message is settled.
- **Core: new optional capability `NativeDeadLetterSettler`** (`SettleNativeDeadLetter(ctx, msg, reason,
  description) (deadLettered bool, err error)`), the native-settle variant of ADR-0039 §5.1 that also reports
  whether it dead-lettered. When a transport has it the `App` calls it in place of `SettleNative` and notifies
  the observer only on `deadLettered == true`. `azureservicebus` already implements it (the method added with
  the previous entry); SQS does not, so its no-op is never counted. `NativeSettler` is unchanged.
- **Core: producer seam for the `otel` span.** `App.PublishEnvelopeWithHeaders(ctx, urn, data, headers, opts...)
  (Envelope, error)` is `PublishWithHeaders` that returns the envelope: the zero `Envelope` and the error when
  `Make` or `Encode` fails (the envelope was never handed to the transport), the envelope that was handed to the
  transport and the transport's error when the publish fails. `App.DefaultQueue()` returns the
  `WithDefaultQueue` value. `Publish` and `PublishWithHeaders` keep their signatures, results and error
  semantics (they now delegate to the new method).
- **`otel`: OpenTelemetry semantic conventions v1.44.0 span shape (ADR-0038).** New `otel.SemconvVersion`
  (`"1.44.0"`) and `otel.SchemaURL` (`"https://opentelemetry.io/schemas/1.44.0"`); create your tracer and meter
  with `trace.WithSchemaURL(otel.SchemaURL)` / `metric.WithSchemaURL(otel.SchemaURL)`. New functional options
  `WithSystem(system)` (the `messaging.system` value: `redis`, `rabbitmq`, `aws_sqs`, `servicebus`, `pulsar`,
  `kafka`, `activemq`, any other value as given), `WithConsumerGroup(group)` (`messaging.consumer.group.name`
  on the consumer span) and `WithMeter(meter)`. `WrapHandler(tracer, handler, opts ...Option)` takes them as
  a trailing variadic (existing calls compile unchanged); the producer is the new `otel.NewPublisher(tracer,
  app, opts...)` with `Publisher.Publish(ctx, urn, data, babelqueue opts...)`, and `otel.Publish` keeps its
  signature and uses the defaults.
  - New attributes: `messaging.operation.type`, `messaging.operation.name`, `babelqueue.urn`,
    `babelqueue.schema_version`, `babelqueue.attempts`, `messaging.consumer.group.name`, and `error.type`
    (`%T` of the error) with the error event and status `Error` on a failure.
  - The producer span starts as the bare `send` and is renamed `send <queue>` (with
    `messaging.destination.name`, `messaging.message.id` and `messaging.message.conversation_id`) from the
    envelope the `App` built, once it was handed to the transport. If the build or the encode fails the span
    stays `send` and carries none of those.
  - A `trace_id` that is not a UUID is preserved untouched and still mapped by `TraceIDOf` (unchanged); the
    consumer wrapper logs a `slog` warning the first time it hashes a given value.
- **`otel`: standard metrics (ADR-0039).** With `WithMeter` the wrappers record `messaging.process.duration`
  (histogram, `s`, semconv advisory buckets), `messaging.client.sent.messages`,
  `messaging.client.consumed.messages` and `babelqueue.retries` (counters, `{message}`), with only
  `messaging.system`, `messaging.operation.name`, `messaging.destination.name` (when known) and `error.type`
  (on a failure of the duration and sent metrics). `otel.NewDeadLetterObserver(opts...)` returns the observer
  that feeds `babelqueue.dlq.messages`; register it with `babelqueue.WithDeadLetterObserver`. Without a meter
  nothing is recorded. The `otel` module now requires `go.opentelemetry.io/otel/metric` directly and needs the
  core version that contains the observer and the producer seam above (the local `replace` resolves it in this
  repo).
- Conformance **1.9.0** vendored from the local `conformance/` copy (`span-shape`, `trace-id` and `metrics`
  sections, scope `otel`; `CONFORMANCE_VERSION` is `1.9.0`). `otel/conformance_test.go` runs all 37 + 43 + 29
  cases, and `conformance_results_test.go` maps the three sections so `results.json` reports them.

### Changed

- **Behaviour change (`kafka`, `pulsar`, `artemis`, `azureservicebus`):** because these transports are now
  `HeaderPublisher`s, a `Redrive` run with `Bypass: true` stamps `bq-replay-bypass` on them and reports
  `Bypassed = true` (previously it fell back to a plain re-publish and `Bypassed` stayed false). On Kafka the
  DLQ record's key is still carried, and on Pulsar the original `bq-job` route and `bq-schema-version` are still
  kept, as on a plain redrive. On Artemis and Azure Service Bus there is no key or route to keep.
- The optional contract mirrors other SDKs write (`bq-attempts` / `bq-delay` on Azure Service Bus, `bq_delay` on
  Artemis, `bq-delay` on Pulsar) are reserved names: they are not accepted from `PublishWithHeaders` and are not
  surfaced in `ReceivedMessage.Headers`.
- **Dashboard-breaking (`otel`, ADR-0038 §5).** The span names are now `send <queue>` / `process <queue>` (was
  `publish <urn>` / `process <urn>`; the URN moved to `babelqueue.urn`), the producer's
  `messaging.destination.name` is the queue (was the URN), and `messaging.system` is the value given to
  `WithSystem`. Update saved queries and alerts.
- **Deprecated, one MINOR (`otel`, ADR-0038 §5).** `messaging.operation` and `messaging.babelqueue.attempts` are
  still written next to `messaging.operation.type` / `.name` and `babelqueue.attempts`; the next MINOR removes
  them. Leaving `WithSystem` out keeps `messaging.system = babelqueue`, which is deprecated too (the module logs
  a one-time warning); pass the broker name.

## [1.18.0, sqs 1.12.0, azureservicebus 1.3.0] - 2026-10-26

Implements conformance **1.8.0** (vendored from the `v1.8.0` release asset, verified with `fetch.sh --check`;
`BQ_CONFORMANCE_VERSION` is now `1.8.0` in `ci.yml` and `release.yml`). The envelope stays at
`schema_version: 1`; nothing here touches the wire (ADR-0037). The new `version_gate_pulsar`,
`version_gate_artemis`, `version_gate_sqs` and `version_gate_asb` sections run and pass (17 cases each).
The core (`v1.18.0`), `sqs` (`sqs/v1.12.0`) and `azureservicebus` (`azureservicebus/v1.3.0`) are each a MINOR;
the two modules' `require` of the core moves to `v1.18.0`, the core version that contains `NativeSettler`.

### Changed

- **Behaviour change (core `App`, `sqs`, `azureservicebus`): with dead-lettering off, SQS and Azure Service Bus
  no longer drop a version-gated message or retry a poison body; they are left to the broker's native
  mechanism (ADR-0037 decision 1 rule 3 and decision 2 "Go and Python"; broker-bindings §3.5, §4.5, §5.7;
  owner decision 2026-10-25).**
  - *Version-gated message* (a `bq-schema-version` the consumer does not support), dead-lettering off and a
    strategy other than `delete` or `dead_letter`: it used to be acknowledged and dropped. It is now
    **not** acknowledged. On SQS there is no `DeleteMessage`: visibility expiry redelivers it (the gate rejects
    it again) and the queue's `RedrivePolicy` moves it to the native DLQ after `maxReceiveCount`. On Azure
    Service Bus it is dead-lettered natively with an explicit `DeadLetter` (reason `unsupported schema version`)
    into `$DeadLetterQueue` instead of `Complete`.
  - *Poison body* (invalid JSON or an identity-less object), dead-lettering off and a strategy other than
    `delete` or `dead_letter`: it used to take the bounded `fail` path (re-publish an empty envelope up to
    `WithMaxAttempts`, then drop). On SQS and Azure Service Bus it is now settled natively **on the first
    delivery** exactly as above (Azure Service Bus reason `poison`): no re-publish, no retry, no ack, body
    unchanged, the event is logged. Every other transport (Pulsar, Artemis, AMQP, Kafka, Redis, memory) keeps
    its behaviour, and `delete` (drop with an ack), dead-lettering on and `dead_letter` (the raw record, then
    ack) are unchanged on SQS and Azure Service Bus too.
  - A deployment that relied on SQS/Azure Service Bus silently dropping these messages now needs a
    `RedrivePolicy` (SQS) or accepts them in `$DeadLetterQueue` (Azure Service Bus), or sets
    `WithDeadLetter(true)` / `StrategyDelete`.

### Added

- **Core: the optional `NativeSettler` transport capability** (`SettleNative(ctx, msg, reason, description)`).
  When dead-lettering is off, the `App` calls it instead of acknowledging a version-gated message (and, in the
  poison route, instead of the bounded retry) on a transport that offers it; the decision is made by the
  capability, never by the transport's name. Transports without it are unchanged.
- **`sqs` and `azureservicebus` implement `NativeSettler`** (SQS: a deliberate no-op, no `DeleteMessage`; Azure
  Service Bus: `DeadLetterMessage` with the reason and description, falling back to `AbandonMessage` for a
  receiver without it).
- **Conformance `version_gate_*` runners** (`version_gate_pulsar` / `version_gate_artemis` through the `App`,
  `version_gate_sqs` / `version_gate_asb` through the real transports) and their entries in the results writer.

### Fixed

- **`release.yml` tests a module before publishing its tag.** A module tag (`redis/v*`, `sqs/v*`,
  `azureservicebus/v*`, `pulsar/v*`, `kafka/v*`, `artemis/v*`, `amqp/v*`, `asynq/v*`, `machinery/v*`, `otel/v*`)
  now runs `go build`, `go vet` and `go test -race` in that module's directory; before, only the core's tests
  ran, so a module could be tagged without its own tests. The core tag (`v*`) is unchanged.

- **`sqs`: the default dead-letter queue name is now `<queue>-dlq` (FIFO `<queue>-dlq.fifo`) (ADR-0037
  decision 7).** The old default `<queue>.dlq` was never a valid Amazon SQS queue name (a name may hold only
  alphanumerics, hyphens and underscores, plus one `.fifo` suffix), so a DLQ write by default could not find a
  queue on real SQS. The core gains the optional `DeadLetterNamer` transport capability
  (`DeadLetterQueueName(queue, suffix)`); the `App` asks it for the DLQ name unless `WithDeadLetterQueue` was
  set, handing it the `WithDeadLetterSuffix` value (empty when none was set), and the `sqs` transport implements
  it. On a FIFO queue the `.fifo` suffix always stays last, an explicit suffix included: `orders.fifo` with
  `WithDeadLetterSuffix("-x")` is `orders-x.fifo`, never `orders.fifo-x` (an SQS FIFO name must end in
  `.fifo`; before, that explicit suffix produced the uncreatable `orders.fifo-x`). An explicit queue name
  behaves as before; every other transport keeps `<queue><suffix>` with the default `.dlq`. Deployments that
  relied on the default must name the SQS DLQ `<queue>-dlq`, or set `WithDeadLetterSuffix(".dlq")` /
  `WithDeadLetterQueue` to keep the old name. An explicitly empty `WithDeadLetterSuffix("")` now counts as "no suffix" on SQS (`-dlq`); before, it made the DLQ the source queue itself.

### Release note for the transport modules

Tag the core `v1.18.0` first, then pin `sqs/go.mod` and `azureservicebus/go.mod` to it (they build today only
through their local `replace => ../`) and tag each as a MINOR: `sqs/v1.12.0` (native settle, `<queue>-dlq`
default) and `azureservicebus/v1.3.0` (native settle). The other modules are unchanged and keep their pins.

## [redis 1.4.0, pulsar 1.4.0] - 2026-10-25

Implements conformance **1.7.0** (vendored from the `v1.7.0` release asset, verified with `fetch.sh --check`;
`BQ_CONFORMANCE_VERSION` is now `1.7.0` in `ci.yml` and `release.yml`). The envelope stays at
`schema_version: 1`; nothing here touches the wire (ADR-0036).

### Changed

- **`redis` module: an identity-less body is poison on both layouts (ADR-0036 decision 4, binding §1.1
  "Identity-less body").** A body that decodes but has neither a valid `job` nor a valid `urn`
  (`babelqueue.ErrNoIdentity`) used to be left to the `App`, which routed it as an unknown URN: dropped under
  `on_unknown_urn: delete`, retried and then dropped with dead-lettering off. The transport now flags it
  `ReceivedMessage.Poison` (zset and legacy `:processing` layout), so the `App` dead-letters it through
  `settleTransportPoison` as the ADR-0035 record (`reason: "poison"`, body spliced untouched) on the first
  delivery in **every** configuration. The handler never runs and nothing is retried. A valid envelope whose
  URN has no handler is unaffected. **Behaviour change** for the `redis` module (MINOR): a deployment that
  relied on `delete` or a disabled dead-letter to discard identity-less bodies now finds them in `<queue>.dlq`.
  The core `App` is unchanged.

- **`pulsar` module: a poison body is bounded across redeliveries (ADR-0036 decision 2).** `Pop` now sets
  `ReceivedMessage.DeliveryCount` to the reconciled count plus one (`bq-attempts`, floored by the native
  redelivery count). A body that does not decode, or has no identity, cannot carry the counter itself, so
  before this the `App` saw 0 attempts on every redelivery: with dead-lettering off, a poison body was
  re-published instead of dropped at `WithMaxAttempts`. Decodable bodies are unaffected (their `attempts`
  already carried the count; the floor only adds the delivery number). Conformance `pulsar_exhaustion`
  (`poison-reconciled-2-dlq-off-drops` and two more) pins it.

### Added

- Conformance runners for the two 1.7.0 sections: `identity_verdict` (core, `TestConformanceIdentityVerdict`)
  and `pulsar_exhaustion` (`pulsar` module, `TestConformancePulsarExhaustion`, drives the real Pulsar transport
  and the `App`), both registered in the `TestConformanceResults` writer.

### Fixed

- `TestCodecOverheadWithinBudget` (GR-8) no longer divides the codec's marginal cost by a fixed 750 µs. The
  reference round-trip is scaled by the runner's own speed (the bare-JSON baseline measured in the same process,
  against its cost on the calibration machine), the two paths are measured alternately and 7 rounds are taken.
  The 2%-of-750 µs budget keeps its meaning on the calibration machine and a codec that slows down relative to
  plain JSON still fails; a slow or contended runner no longer does. R1 measured 1.0 to 2.09% on CI with the
  fixed reference (envelope/bare ratio 4.5 to 4.8x each time); the scaled gate reads about 0.8% on a dev machine and 0.8 to 1.0% under heavy CPU contention.

### Release note for the transport modules

No core tag: the core changed only in tests, CI and the vendored conformance suite. Tag the two changed
modules as MINORs: `redis/v1.4.0` (identity-less poison behaviour change) and `pulsar/v1.4.0` (bounded poison
redelivery). The other modules are unchanged and keep their pins.

## [1.17.0] - 2026-10-24

Implements conformance **1.6.0** (vendored from the local, untagged `conformance/` copy until the tag is
cut). The envelope stays at `schema_version: 1`; nothing here touches the wire.

### Added

- **Redis, Laravel layout (ADR-0033):** Laravel's pop script as reserve (attempt count `job.attempts+1`,
  ack is `ZREM :reserved`, poison path for undecodable heads), `Transport.PublishDelayed(ctx, queue, env,
  delay)`, `Transport.Release(ctx, msg, delay)` (one script; an undecodable head returns `ErrReleaseUnsupported`
  and is never re-encoded, so there is no push+ack fallback for it), migrate of `:delayed`
  then `:reserved` before every pop, `WithMigrationBatchSize`, `WithoutRetryAfter`, 90 s default
  `retry_after`, and a block slice of at most 1 s in every blocking wait. The `cjson` re-encoded
  `:reserved` member is the documented Laravel compatibility exception.
- **Redis, legacy `:processing` mode:** a deadlines sorted set `<q>:processing:deadlines` with
  `<token>:<raw>` members (32-hex `crypto/rand` token), a sweep before every reserve, and ack/release/DLQ
  gated on the deadline member (a late ack touches nothing). Replaces the crash-orphaned `:processing`
  behaviour.
- **Core transport poison signal:** `ReceivedMessage.Poison` and the optional `DeadLetterer` interface
  (`DeadLetter(ctx, msg, dlq, body)`). A delivery a transport flags as poison is dead-lettered by the
  `App` with its body untouched, before any decode, handler or retry, and in EVERY configuration
  (including `deadLetter=false`, `StrategyFail`/`Delete`/`Release`). Used by the Redis legacy
  `:processing` layout (a body the core `Decode` rejects, dead-lettered raw on the first delivery) and by
  the Redis Laravel layout (reserve script `{job, job}` answer, and bodies the script's `cjson` accepts but the core `Decode`
  rejects: string `meta`/`data`, numeric `trace_id`, fractional `attempts`); the DLQ write is gated on the
  reservation.
- **`App` retry backoff (ADR-0034 §9):** `WithRetryBackoffMultiplier`, `WithRetryBackoffMax`, `WithRetryJitter`
  (`JitterNone` | `JitterFull`); `d(n) = min(max, base * mult^(n-1))`. The defaults keep the current
  behaviour. Not applied on Kafka.
- **Kafka:** `DefaultRetryTiers` / `DefaultRetryTiersMs`, `Transport.PublishRetryForAttempt`, and the
  re-inject consumer `Transport.NewReinjector` / `Reinjector.Run` (waits from `record.timestamp`, byte
  for byte carry, commit after the write ack).

### Changed

- The Redis poison dead-letter element is now the ADR-0035 record (raw splice, or the `raw`/`raw_encoding` wrapper) carrying a `dead_letter` block, instead of the bare element (broker-bindings section 1). A legacy `__bq_frame` header is unwrapped, not re-applied. Non-DLQ behaviour is unchanged.
- Redis legacy `:processing` mode: `Release` is now an immediate, reservation-gated move (late release
  touches nothing), and a body that cannot be decoded returns `ErrReleaseUnsupported` instead of being
  re-queued verbatim. Such a body is flagged `Poison` on delivery, so the `App` dead-letters its raw bytes
  to `<q>.dlq` on the first delivery in every configuration (binding section 1.1): it can neither loop
  forever nor be dropped.
- Redis Laravel layout: `PublishWithHeaders` drops the headers and writes the bare envelope (ADR-0033 §5); a
  `traceparent` is not carried in that mode (`trace_id` stays in the envelope).
- CI/release pin the `fetch.sh` they run to `BQ_FETCH_SH_SHA256` and check it with `sha256sum -c`;
  `BQ_CONFORMANCE_VERSION` is now `1.6.0`.
- Kafka: the poison/identity test table is the conformance `kafka_poison` section; the Go-owned
  `kafka/testdata/poison-trigger-set.json` is removed.
- Poison DLQ raw record follows ADR-0035 (behaviour change): a body that is not valid UTF-8 is now carried as
  lossless standard base64 plus `raw_encoding: "base64"` (was lossy U+FFFD substitution); a strict JSON object is
  spliced byte for byte (numbers, repeated members kept), and an object that already has a top-level
  `dead_letter` is wrapped instead of overwritten. Runs the conformance `poison_dlq` section.

### Fixed
- **Invalid UTF-8 is poison in both Redis layouts (broker-bindings section 1.1).** A stored value (or zset `:reserved` member) that is not valid UTF-8 is dead-lettered on first delivery as the ADR-0035 `raw`/`raw_encoding: "base64"` wrapper, even when the codec or `cjson` could decode it: it is never handed to a handler and never retried, released or re-published, and the exact stored bytes are used for the settle script, so no byte is rewritten.
- **A legacy `__bq_frame` value with invalid UTF-8 keeps its exact bytes.** The default-layout poison path no longer unframes such a value (decoding the frame's JSON replaced the bad bytes inside its body with U+FFFD); the whole stored value is the dead-letter body, so the ADR-0035 base64 record is lossless.

### Deprecated

- `kafka.Transport.PublishRetry(ctx, from, delay)`: use `PublishRetryForAttempt`. Behaviour unchanged.

### Notes

- Retry topics SHOULD be created with `message.timestamp.type=LogAppendTime`.
- The live-broker tests (Redis, Kafka integration) skip without a broker.
- The `redis` module now uses `ReceivedMessage.Poison` and `DeadLetterer`, so it requires a core release
  that contains them (core v1.17.0). It builds today only through its local
  `replace => ../`; cutting the core tag and pinning `redis/go.mod` to it is a release step outside this
  change.

### Release note for the transport modules

Tag the core `v1.17.0` first, then pin the changed modules to it and tag each as a MINOR:
`redis/v1.3.0`, `kafka/v1.5.0`. The other modules are unchanged and keep their pins.

### Release note for the transport modules

Tag the core `v1.17.0` first, then pin the changed modules to it and tag each as a MINOR: `redis/v1.3.0`
(zset layout, delayed publish, legacy sweep, ADR-0035 poison records) and `kafka/v1.5.0` (re-inject consumer,
attempt-based retry tiers, poison route). The other modules are unchanged and keep their pins.

## [1.16.0] - 2026-10-19

Behaviour change in the core's decode (ADR-0032 section 6); the envelope stays at `schema_version: 1`.
The changed transport and helper modules are tagged separately and require this core.

### Added

- **`ErrNoIdentity`** (core). `Decode` and `json.Unmarshal` return it for an identity-less document (see
  Changed).
- **Redis (section 1.1), Laravel-compatible layout**, opt-in on `redis.Transport`: `WithLaravelLayout(prefix)`
  (ready list, `:delayed` / `:reserved` sorted sets and `:notify` wake-up list under the Laravel prefix),
  `WithRetryAfter(d)` (reservation window), `Transport.Keys(queue)` and `LaravelKeys(prefix, queue)` plus
  the `Keys` type. The default layout is unchanged. The reserved value is the stored value byte-for-byte
  (payload identity, section 1.2). Not implemented: incrementing `payload.attempts` in Redis and scheduling
  a delayed publish.
- **SQS: `Transport.PublishDelayed(ctx, queue, body, delay)`** with `ErrInvalidDelay` and `MaxDelaySeconds`
  (900). A delay over the cap, or any delay on a FIFO queue, is rejected and nothing is sent.
- **Kafka retry tiers (section 6.4/6.5)**: `WithRetryTiers`, `RetryTopic`, `Transport.PublishDelayed`,
  `Transport.PublishRetry` and `ErrDelayUnsupported`. These only write to the `<topic>.retry.<n>` topics.
  The Go SDK ships **no re-inject consumer** (retry topic -> work topic, honouring `bq-delay`), so the
  caller must run one (or another SDK's); without it a delayed or retried message is never redelivered.
- **`otel.ExtractTraceparent(traceparent, envelopeTraceID)`** and the `otel.Extracted` result type: the
  trace identity a consumer span really gets, resolved through the same extraction `WrapHandler` uses.
- Conformance: `TestConformanceResults` runs the core and every transport module's conformance sections
  against the vendored suite and writes `results.json` when `BQ_CONFORMANCE_RESULTS` is set (ADR-0032);
  the core release publishes it as an asset.

### Changed

- **`Decode` / `json.Unmarshal` fail with `ErrNoIdentity` for an identity-less document** (no valid `job`
  and no usable `urn`), including a bare JSON `null`. A non-string `job` is ignored with a warning, a
  blank `job` falls back to `urn` silently. Migrate with `errors.Is(err, babelqueue.ErrNoIdentity)`.
- **The consume paths apply the same rule.** `App` dispatch, `Redrive` and every transport module decode
  with the strict `Decode`; an identity-less body is poison (dead-lettered), never dispatched. The one
  exception is a message whose transport supplied the identity itself (`ReceivedMessage.RouteURN`), which
  is still routed by that URN and keeps its decode warnings.

### Notes

- Kafka: until a re-inject consumer exists in the Go SDK, `PublishDelayed` / `PublishRetry` are
  publish-side only (see Added).
- Redis, Laravel layout: `WithPollTimeout(0)` (or a zero `Pop` timeout) waits indefinitely, like the
  default layout; due delayed and expired reserved members are still migrated while it waits.

### Release note for the transport modules

Tag the core `v1.16.0` first, then pin the changed modules to it and tag each as a MINOR (strict decode on
the consume path, plus the module additions above): `amqp/v1.2.0`, `artemis/v1.2.0`,
`azureservicebus/v1.2.0`, `kafka/v1.4.0`, `machinery/v1.1.0`, `otel/v0.3.0`, `pulsar/v1.3.0`,
`redis/v1.2.0`, `sqs/v1.11.0`. `asynq`, `idempotency-postgres` and `idempotency-redis` are unchanged and
keep their pins.

## [1.15.0] - 2026-10-17

Minor; the envelope stays at `schema_version: 1` — ADR-0031. Only the core module is tagged; the
transport and helper modules are unchanged and keep their pins.

### Added

- **`WithMeta(key, value)` producer option** writes a custom key into `meta` (vendor data belongs under
  `meta.ext.<vendor>`). It is rejected, from `Make`, when the key collides with a core meta key
  (`ErrReservedMetaKey`), is a forbidden key (`ErrForbiddenKey`), is empty (`ErrEmptyMetaKey`) or is
  repeated (`ErrDuplicateMetaKey`).
- **`Encode` rejects forbidden keys.** A top-level `timestamp`/`urn`, a forbidden `meta` key or a core
  meta key found in the preserved unknown keys now fails with `ErrForbiddenKey` / `ErrReservedMetaKey`
  instead of being written to the wire. Keys dropped on decode never reach this path.
- The `App` consumer logs every decode warning (`Envelope.Warnings()`) with `slog.Warn` (constant message
  `babelqueue: decode warning`, the finding as the `warning` attribute), including for a message that is
  about to be dead-lettered as poison; the message is still processed.
- Conformance runner: the `extension_write` and `encode_reject` sections, and the optional 1.4.0 fields
  (`expect_absent_after_reencode`, `apply_dead_letter` via `Annotate`, `expect_dead_letter`,
  `expect_preserved` for `forbidden_keys`).

### Changed

- **Decode: a blank `job` falls back to `urn`.** `job` that is missing, empty or only ASCII whitespace
  (space, `\t`, `\n`, `\v`, `\f`, `\r`) is treated as absent and the identity is read from `urn`; the
  `urn` key is not retained. When `job` is not blank and `urn` is also present, `job` wins and `urn` is
  dropped with a warning naming `/urn`.
  The `urn` alias is copied into `job` verbatim (not trimmed), like the other SDK cores. A `urn` that is
  not a string is dropped with the same `/urn` warning.
- **`json.Unmarshal` into an `Envelope` now resolves the `urn` alias like `Decode`.** `Envelope.UnmarshalJSON`
  used to leave the alias unresolved; it now shares one code path with `Decode`, so a blank-ASCII or missing
  `job` takes the string `urn`, and `job` next to `urn` keeps `job` and reports the dropped `/urn` through
  `Warnings()`. Both entry points return identical envelopes.
- **`Redrive` logs decode warnings.** A DLQ body that decodes with warnings (a dropped forbidden key) is
  still redriven, and each warning is now logged with `slog.Warn` (`babelqueue: decode warning`, the finding
  as `warning`, the DLQ name as `queue`), as the `App` consumer does.
- **Behaviour note:** a message whose `job` is blank and has no `urn` is now routed down the poison
  path (unknown URN with an empty name) instead of the unknown-URN path with the whitespace as its name.
- **Behaviour note:** `Accepts()` now returns false for a `job` made only of ASCII whitespace with no
  usable `urn` (it used to accept it).
- CI only: `scripts/check-coverage.sh` now prints the `go test` output when the suite fails, so a
  failing test in the coverage job is named in the log instead of surfacing as a bare exit code.

## [1.14.0] - 2026-10-12

### Changed

- **core `Decode`: envelope keys are matched with their exact, case-sensitive spelling.** Go's
  `encoding/json` folds key case, so a body such as `{"JOB": "urn:..."}`, `"Data"` or `"META"` used to
  be accepted here while the PHP, Python, Node, Java and .NET cores treated it as unknown. A wrongly
  cased key is now an unknown key: it is preserved and re-emitted unchanged (GR-5) and never fills a
  canonical field, so a body whose only job key is `JOB` decodes with an empty `job`
  (`Accepts()` is false and a consumer routes it down the unknown-URN path, i.e. dead-letters it when
  that strategy is on) instead of being processed. A duplicate key is last-wins and never merged
  (`data` objects are not combined; a later `meta`/`dead_letter` block replaces the earlier one), and
  a wrong JSON type in any duplicate of a typed member is a decode error, i.e. poison. The `urn`
  alias is kept, with its exact spelling only. The encode output is byte-identical and
  `meta.schema_version` stays 1. Conformance suite 1.3.0 locks the behaviour in all six cores.

### Fixed
- **core `Redrive`: a failed restore write now rewinds the DLQ record.** When writing a DLQ
  message back to the DLQ fails (dry run, unselected, undecodable body, failed redrive write) and
  the transport implements the optional `Rewinder` capability, `Redrive` calls `Rewind` so the
  record is redelivered and a later cumulative commit (Kafka) cannot move the group past it; it is
  still never acknowledged. If the rewind fails too, both errors are returned together
  (`errors.Join`); a failed redrive publish and its failed restore are likewise reported together
  instead of dropping the restore error. A failed redrive publish (or re-encode) whose restore
  succeeds also aborts the run, so it rewinds too: the rest of the drained batch was popped but
  never processed or acknowledged and must be redelivered (the restored record is already
  acknowledged, so the rewind lands past it and does not duplicate it); the original error is then returned
  unchanged. Transports without `Rewinder` behave as before; every transport that implements
  `Rewinder` (Kafka, and the Artemis, Pulsar and Azure Service Bus transports) now sees these
  `Rewind` calls. No new exported API; envelope unchanged.

### Release note for the transport modules

Tag the core `v1.14.0` first, then `kafka/v1.3.0` (MINOR: pinned to core 1.14.0, so exact-case keys
decide poison and a failed restore rewinds the partition; poison parity with the shared trigger
table is tested). The other transport modules are unchanged and keep their pins.

## [1.13.0] - 2026-10-11

### Added

- **core `Redrive`: now uses the optional `KeyedRepublisher` capability.** A DLQ redrive (ADR-0026)
  re-publishes through `PublishFrom` when the transport implements it, for both the write to the
  work topic and the restore write back to the DLQ (dry run, unselected, undecodable body, failed
  redrive write), so broker-native per-message metadata such as the Kafka record key is carried
  over. A transport without the capability behaves exactly as before (route-preserving plain
  publish); with `Bypass` set, a `HeaderPublisher` still takes precedence for the redrive write.
  No new exported API; envelope, `dead_letter` block and header projection unchanged. Core MINOR.

### Fixed

- **core `Redrive`: a failed restore write no longer acks the DLQ message.** When writing a
  message back to the DLQ fails (dry run, unselected, undecodable body, failed redrive write), the
  error is now returned and the DLQ message is not acknowledged, so it stays on the DLQ instead of
  being lost. Previously the restore error was swallowed and the message was acked
  unconditionally. Matches the Java and .NET SDKs.
- **`kafka`: the restore write back to the DLQ now preserves the record exactly.** Key, headers
  and value (including a null value or a non-UTF-8 body) are written back byte-for-byte, matching
  the Java and .NET Kafka transports.
- **`kafka`: a DLQ redrive now keeps the DLQ record's key.** Redrive through the `kafka`
  `Transport` (`KeyedRepublisher`) carries the key byte-for-byte on the redrive write and on the
  restore write back to the DLQ (a null key stays null and a non-empty key is carried
  byte-for-byte; never synthesised), per contract §6.5. An empty key is the exception: see
  Known limitations. Requires the core release containing the `Redrive` change above.
- **`kafka`: core pin raised to `v1.13.0`.** Keyed redrive and the no-ack-on-failed-restore fix
  live in the core `Redrive`; the local `replace => ../` hides a stale pin from the repo's own
  tests but not from a consumer.

### Known limitations

- **`kafka`: an empty (zero-length) record key is written back as a null key.** kafka-go's
  high-level `Reader` (v0.4.51) cannot tell an empty record key from a null one: it returns a nil
  `Message.Key` for both. Every record the Go consumer reads therefore loses an empty key, so the
  consumer's retry and DLQ writes, and a DLQ redrive (which pops through the same `Reader`), write
  a null key instead. Null and non-empty keys are carried byte-for-byte. The other SDKs preserve
  an empty key (contract §6.5 SHOULD); a fix would need a protocol-level reader instead of
  `kafka.Reader`. The live integration test pins this behaviour.

### Release note for the transport modules

Tag the core `v1.13.0` first, then `kafka/v1.2.1` (PATCH: keyed redrive, byte-exact restore).
The other transport modules are unchanged and keep their pins.

## [1.12.0] - 2026-10-11

### Added

- **core: optional `KeyedRepublisher` transport capability** (`PublishFrom(ctx, queue, body, from)`).
  The `App` now hands the received message to a transport that implements it for every re-publish
  it makes on that message's behalf (retry, unknown-URN release fallback, dead-letter writes), so
  broker-native per-message metadata the plain `Publish` cannot express can be carried over.
  Additive and opt-in (a transport without it behaves exactly as before); this new exported
  interface makes the next core release a MINOR.

- **`kafka`: `(*Transport).Close()` and `ErrClosed`.** `Close` closes the readers the transport
  opened and, when it built its own Writer (no `WithWriter`), that Writer and its private kafka-go
  Transport; an injected Writer is left to its owner. After `Close`, `Pop` and `Ack` return
  `ErrClosed` and never open a new reader; a second `Close` is a no-op. New public API, so the
  `kafka` module is released as a MINOR.

### Fixed

- **`kafka`: a retry or dead-letter re-publish now keeps the consumed record's key.** The
  `kafka` `Transport` implements `KeyedRepublisher`: the retry re-publish, the envelope
  dead-letter write and the raw / version-gated (poison) dead-letter write carry the original
  record key byte-for-byte (a null key stays null, an empty key stays empty; a key is never
  synthesised). Previously the key was dropped (contract §6.5). Partition equality is not
  guaranteed. Envelope, `dead_letter` block and header projection are unchanged; the `kafka`
  module's next release is a MINOR with the core.

- **core `App`: a failed re-publish on the retry and unknown-URN release paths no longer loses the
  message.** When a transport has no in-place `Releaser` (or reports `ErrReleaseUnsupported`), a
  retry (handler error / `StrategyFail`) and a `StrategyRelease` unknown URN fall back to
  re-publish + ack; the re-publish error was discarded and the message acknowledged anyway. It is
  now treated like a failed dead-letter write: the message is not acknowledged, the failure is
  logged and reported to `WithReleaseErrorHandler`, and the message is handed back to the broker
  (`Rewinder` when the transport has it, otherwise it stays reserved and is redelivered per the
  transport's reservation semantics, e.g. a Redis message stays in its processing list until
  recovered). An envelope re-encode failure on the retry path is handled the same way. No
  public API, envelope or `dead_letter` change; core PATCH.

- **`kafka`: the default Writer no longer shares kafka-go's default Transport and now waits for
  broker acknowledgement.** The Writer `New` builds (when no `WithWriter` is given) used the shared
  default `kafkago.Transport`, whose 6s metadata cache also holds a negative answer, so the first
  write to a topic created moments earlier could fail with `Unknown Topic Or Partition`; and its
  `RequiredAcks` was the zero value (`RequireNone`), so a write was reported successful without
  waiting for any broker acknowledgement and broker-side produce failures (for example a failed
  retry or dead-letter re-publish) went unnoticed. It now uses a module-owned
  `Transport{MetadataTTL: 1s}` and `RequiredAcks: RequireAll`; such a failure is returned and the
  core `App` does not acknowledge the record (it is handed back). Impact: `Publish` latency now
  includes the in-sync replicas' acknowledgement. A Writer injected with `WithWriter` is unchanged.
  No envelope or wire change.

- **`kafka`: core pin raised to `v1.12.0`.** Key preservation needs the core `KeyedRepublisher`
  capability and the no-ack-on-failed-republish fix lives in the core `App`; the local
  `replace => ../` hides a stale pin from the repo's own tests but not from a consumer.

### Release note for the transport modules

Tag the core `v1.12.0` first, then `kafka/v1.2.0` (MINOR: `Close()`/`ErrClosed`, module-owned
Transport, key preservation). The other transport modules are unchanged and keep their pins.

## [1.11.1] - 2026-10-11

### Changed

- **core `App` and the gating transports (`kafka`, `artemis`, `sqs`, `pulsar`, `azureservicebus`):
  a version-gated delivery is dead-lettered as the incoming raw body, byte-identical.** The
  `bq-schema-version` gate (`bq_schema_version` on Artemis) rejects a message "without decoding it"
  (contract `broker-bindings.md` §3.7, §4.7, §5.7, §6.7, §7.7); the `App` previously decoded the body
  anyway and wrote a `dead_letter{reason: "unknown_urn"}`-annotated record, which made Go differ
  from Java, .NET and Node (they forward the raw value). The `App` now checks the gate route before
  decoding and publishes `ReceivedMessage.Body` to the dead-letter queue unchanged: no decode, no
  `dead_letter` block. A failed dead-letter write is still not acknowledged (the `Rewinder` /
  stay-reserved pattern is unchanged), the delivery is still never retried, `StrategyDelete` and
  dead-lettering off still drop it, and the poison, handler-error and unknown-URN dead-letter
  records are unchanged. Impact: a DLQ consumer that expected an annotated `unknown_urn` record
  for a version-gated message now receives the original body instead (the rejected version is still
  reported through `WithOnSchemaVersionRejected`). The `Transport` API only carries a body, so the
  Java/.NET/Node forwarding of the source key and headers is not reproduced. No wire change; this
  reverses the annotated-record decision of the previous release's gate work. The transport
  modules (`kafka`, `artemis`, `sqs`, `pulsar`, `azureservicebus`) need no code change of their
  own - they already hand the raw body over - but should pin the core release that carries this.

### Fixed

- **core `App`: an undecodable (poison) body is dead-lettered wrapped, with no retry.** Previously the
  `StrategyRelease` (and `StrategyFail` / `StrategyDeadLetter`) paths handed a body that does not
  decode to the retry machinery with an empty `Envelope`, which re-published an empty envelope and
  finally dead-lettered an annotated empty one, so the original body was lost. With dead-lettering
  on (`WithDeadLetter(true)` or `StrategyDeadLetter`) the body is now dead-lettered at once, never
  retried, and acknowledged only after the DLQ write succeeded. The record follows the PHP
  reference (ADR-0009, `error-handling.md` §6): a body that is a JSON object keeps its keys and
  values (key order and whitespace are normalised), any other body is carried as
  `{"raw": <body>}`, and a `dead_letter` block with `reason: "poison"` is added (a body that is
  not valid UTF-8 is stored with U+FFFD substitutions). A failed write is not acknowledged:
  the message is handed back (`Rewinder` when the transport has it, otherwise it stays reserved), and the failure is reported to
  `WithDeadLetterErrorHandler`.
  `StrategyDelete` still drops it, and with dead-lettering off the behaviour is unchanged.
- **core `App`: a failed dead-letter write is no longer swallowed.** After retries were exhausted
  (or for an unknown URN under `StrategyDeadLetter`) the `App` ignored a DLQ publish error and
  acknowledged the message anyway, losing it. It is now left unacknowledged and handed back the
  same way as a version-gated delivery. Note that on redelivery the handler runs again until the
  DLQ write succeeds (with a `Rewinder` transport, paced by `WithRewindPause`, 1s by default), so
  a handler with side effects should be idempotent (see the idempotency helper, ADR-0022).
- **`artemis`: a `bq_schema_version` application property that is present with a null value is
  treated as absent.** Previously the §7.7 gate rejected a null value as an unsupported version
  (dead-letter path); it now falls through to the normal decode path, like a missing property and
  like Azure Service Bus (`null` = no version). Locked by a new `null` case in the shared
  conformance `artemis.schema_version_gate`. No wire change.

- **`sqs`, `azureservicebus`, `kafka`, `artemis`, `pulsar`: core pin raised to `v1.11.1`.** The
  raw gate dead-letter forward and the poison/failed-DLQ-write fixes live in the core `App`; the
  local `replace => ../` hides a stale pin from the repo's own tests but not from a consumer.

### Release note for the transport modules

Tag the core `v1.11.1` first, then the modules: `artemis/v1.1.1`, `kafka/v1.1.1`, `sqs/v1.10.1`,
`azureservicebus/v1.1.1` and `pulsar/v1.2.1` (each PATCH: core pin only, plus the `artemis` null fix).

## [1.11.0] - 2026-10-10

### Added

- **core: `Rewinder`, `WithDeadLetterErrorHandler`, `WithRewindPause`, `TruncateDeclaredVersion`.**
  New exported API for the version-gate dead-letter path: the optional `Rewinder` transport
  interface (`Rewind(ctx, msg)`), the `WithDeadLetterErrorHandler(func(ctx, msg, err))` hook, the
  `WithRewindPause(d)` option and the `TruncateDeclaredVersion` helper. See the `### Fixed`
  entries below for the behaviour.
- **`sqs`, `azureservicebus`, `kafka`, `artemis`: `WithOnSchemaVersionRejected(func(version, queue string))`**
  option (same signature as `pulsar`), and `Rewind` on `pulsar`, `azureservicebus`, `kafka` and
  `artemis` (implementing `Rewinder`). No wire change.

### Fixed

- **core `App`: a version-gated delivery is dead-lettered directly, with no retry.** A delivery
  whose transport handed it over under the reserved `babelqueue:unsupported-schema-version:<v>`
  route (the `bq-schema-version` gate) can never be handled by any registered handler, so
  retrying it only delays the same outcome. The `App` no longer sends it through `routePoison`'s
  bounded retry: with `WithDeadLetter(true)` (or `StrategyDeadLetter`) it publishes one annotated
  record (reason `unknown_urn`, the rejected version in the recorded cause) to the dead-letter
  queue and acknowledges the original, and without dead-lettering it acknowledges (drops) it. This
  holds for the `StrategyFail`, `StrategyRelease` and `StrategyDeadLetter` strategies, for any `WithMaxAttempts`,
  for an undecodable body, and for every transport that gates (`pulsar`, `sqs`, `azureservicebus`,
  `kafka`, `artemis`), matching the Python SDK. Handler failures and genuinely unknown URNs keep
  their bounded retry. `StrategyDelete` is the exception, as in the Python SDK: it drops a
  version-gated delivery (acknowledged, no dead-letter record) even with dead-lettering on. No
  wire change. Transports must pin the core release that carries this change to get the direct
  dead-letter path.
- **core `App`: a version-gated delivery whose dead-letter write fails is never acknowledged.**
  The failure is logged (`log/slog`) and reported to the new
  `WithDeadLetterErrorHandler(func(ctx, msg, err))` hook; the handler is never called and the
  retry path is never used. The message is handed back to the broker through the new optional
  `Rewinder` transport interface (`Rewind(ctx, msg)`), then the consume loop pauses
  `WithRewindPause(d)` (default 1s, as in the Python SDK) before the next poll. Transports
  without `Rewinder` (`sqs`: the message reappears after its visibility timeout) simply leave it
  unacknowledged. `kafka` implements `Rewind` by closing the cached group reader so the next
  `Pop` resumes from the last committed offset, i.e. the failed record: because the offset
  commit is cumulative, the commit never passes it. `artemis` releases the delivery
  (`ReleaseMessage`), `azureservicebus` abandons the lock (`AbandonMessage`). New exported API:
  `Rewinder`, `WithDeadLetterErrorHandler`, `WithRewindPause`, `TruncateDeclaredVersion`.
  The message is handed back (`Rewind`) before the hook is called, and a panic in the hook is
  recovered and logged, so a faulty hook cannot keep the message from being rewound.
  Transports must pin the core release that carries these additions.
- **`pulsar`: implements `Rewinder`.** When the `App` cannot write the dead-letter record for a
  version-gated message, `pulsar.Transport.Rewind` hands it back with `Nack` on the consumer so
  the broker redelivers it after the negative-ack delay; the message is never acked. The package
  doc no longer describes the gate as going through the bounded retry path (it is dead-lettered
  directly). Pin the `pulsar` module to the core release that carries `Rewinder`.
- **`sqs`, `azureservicebus`, `kafka`, `artemis`: the rejected `bq-schema-version` is bounded.**
  The declared value placed in the `WithOnSchemaVersionRejected` hook, in the reserved route and
  therefore in the dead-letter record's error is at most its first 64 characters plus `...`
  (`babelqueue.TruncateDeclaredVersion`), matching the Java and .NET SDKs; the gate comparison
  itself still uses the full value.
- **`sqs`, `azureservicebus`, `kafka`, `artemis`: pre-decode `schema-version` gate** (broker-bindings
  §3.7, §4.7, §6.3/§6.7, §7.7). `Pop` now reads the `bq-schema-version` message attribute /
  application property / record header (`bq_schema_version` on Artemis, ADR-0017) before it decodes
  the body, like the `pulsar` module already did. A missing or blank (ASCII whitespace) value takes
  the normal path; any other value that is not exactly the core's supported version (compared as-is,
  never trimmed) is not decoded and is routed through the core's reserved
  `babelqueue:unsupported-schema-version:<v>` route, so the `App` dead-letters it directly (see
  the core entry above) instead of mis-decoding a future-version body. On Azure Service Bus the
  application property is AMQP-typed: the string `"1"` and a native integer `1` of any width
  (signed or unsigned) are accepted, and so is a null value (it carries no version, so it takes the
  normal path like a missing property); every other value or type is rejected, floating-point
  values included (`1.0` too), as in the Java and .NET SDKs. Each module gains the optional
  `WithOnSchemaVersionRejected(func(version, queue string))` hook (same signature as `pulsar`).
  The only API addition; no wire change (`schema_version` stays `1`). On `kafka` the rejected
  record's delivery count is derived from its `bq-attempts` header.
- **`sqs`, `azureservicebus`, `kafka`, `artemis`, `pulsar`: core pin raised to `v1.11.0`.** The
  modules depend on the `Rewinder` interface and the direct dead-letter path of this core release
  (and `sqs` previously required `v1.9.0`, which predates `ReceivedMessage.RouteURN` and the
  reserved route); the local `replace => ../` hides a stale pin from the repo's own tests but not
  from a consumer. `pulsar` additionally gains the shared conformance reader for
  `schema_version_gate` (its gate is unchanged).

### Release note for the transport modules

Tag the core `v1.11.0` first (new exported core API: `Rewinder`, `WithDeadLetterErrorHandler`,
`WithRewindPause`, `TruncateDeclaredVersion` - MINOR), then the modules: `sqs/v1.10.0`,
`azureservicebus/v1.1.0`, `kafka/v1.1.0`, `artemis/v1.1.0` (each: new `WithOnSchemaVersionRejected`
option, MINOR) and `pulsar/v1.2.0` (new `Transport.Rewind`, MINOR).

## [1.10.0] - 2026-10-10

### Added

- **`ReceivedMessage.RouteURN` routing seam** (core, MINOR). An optional field a transport can
  set when its broker carries the URN out of band. When non-empty the `App` looks the handler
  up by it instead of the decoded body's URN; empty (the default for every existing transport)
  keeps routing on the body. The body is never rewritten, so the handler, the retry re-publish
  and the dead-letter record all carry the producer's original body. No wire change.
- **`RoutedPublisher` optional transport capability** (core, MINOR). `PublishRouted(ctx, queue,
  body, routeURN)`. When a delivery carries a `RouteURN` and the transport implements it, the
  `App` uses it for its retry, unknown-URN release and dead-letter writes, and `Redrive`, so the broker's routing
  property keeps the original value across attempts (no flip to the body URN on the second
  delivery, and the DLQ record keeps it too). Transports without it, and deliveries without a `RouteURN`, use plain `Publish`.
  The `pulsar` module implements it (`bq-job` pinned to the route URN; blank derives from the
  body). No wire change.

### Fixed

- **Pulsar consumer version-gates on `bq-schema-version`** (`pulsar` module, broker-bindings §5.7
  step 3). A message whose `bq-schema-version` property is present but not the core's supported
  version (`"2"`, `"x"`, `"01"`, ...) is now rejected **before its body is decoded**: `Pop` hands
  it to the `App` unchanged under a reserved route (`babelqueue:unsupported-schema-version:<value>`)
  that no handler owns, so it is quarantined through the existing unknown-URN retry /
  dead-letter path (the error names the rejected version). A missing or blank property, and `"1"`,
  behave exactly as before. "Blank" is the same set in every SDK: the empty string or only ASCII whitespace (space, `\t`, `\n`, `\v`, `\f`, `\r`); anything else (NBSP, U+001C-U+001F, U+0085, U+FEFF, U+3000, ...) is not blank and is rejected unless it is exactly the supported version. (Go `strings.TrimSpace` is not used: it also trims Unicode spaces.) No wire change. (A post-decode `Envelope.Accepts()` check in the
  `App` dispatch path is out of scope.) The reserved route is an in-process marker only: it
  also carries the delivery's original `bq-job`, and the retry / dead-letter re-publish writes
  that original `bq-job` (or, when the delivery had none, the body's job) plus the original raw
  `bq-schema-version` back, never the sentinel, so a redrive meets the same gate. The new
  optional `WithOnSchemaVersionRejected(func(version, queue string))` hook (additive) names the
  rejected version, including for a body that is not valid JSON, which the `App` quarantines
  as a poison message whose error names the reserved route.
- **Pulsar consumer follows broker-bindings §5.2 / §5.7** (`pulsar` module). `Pop` now routes
  on the `bq-job` property (the body's `job` is used only when the property is absent or
  blank) and takes `attempts` from the authoritative `bq-attempts` property (the body's value
  is used when the property is absent or not a plain non-negative ASCII-decimal integer that
  fits a 32-bit int), then raises it to `max(.., RedeliveryCount)`. Previously the body decided
  both and `bq-attempts` was never read. Routing is done through the new
  `ReceivedMessage.RouteURN` (filled from `bq-job`); the body's `job` / `urn` alias is **not**
  rewritten, so a `bq-job` / body mismatch no longer leaks into retries or the DLQ. A body with
  no `job` is still rejected as non-conformant. The new optional
  `pulsar.WithOnRoutingMismatch(func(propertyURN, bodyURN string, env *babelqueue.Envelope))`
  option reports a mismatch for an accepted envelope, after attempts are reconciled (a panic in
  it is recovered; delivery and ack are unaffected). No wire change.
- **`StrategyRelease` no longer loops on a transport version-gated delivery** (core `App`). A
  delivery whose `RouteURN` starts with the reserved `babelqueue:unsupported-schema-version:`
  prefix (the `pulsar` module's `bq-schema-version` gate, broker-bindings §5.7 step 3) can never
  be handled, yet `StrategyRelease` re-published it unchanged on every delivery, forever. It now
  takes the same bounded path as an empty-URN message: `StrategyRelease` is treated as
  `StrategyFail` (attempts + 1 re-publish, then dead-letter or drop); the other strategies are
  unchanged and the error still names the rejected version. A genuinely unknown URN under
  `StrategyRelease` is still released verbatim. No public API or wire change.
- **Release note for the `pulsar` module:** it now depends on the core's
  `ReceivedMessage.RouteURN`, so `pulsar/v1.1.0` (MINOR: new `WithOnRoutingMismatch` /
  `WithOnSchemaVersionRejected` options and `PublishRouted`) must `require` core `v1.10.0`, which
  ships this seam and the version-gate `StrategyRelease` fix above (the module resolves the core
  through `replace ../` locally).

## [1.9.0] - 2026-10-03

Forward-compatible re-emit, Unicode-correct `minLength`, the SQS §3 in-place release,
and a Go 1.24 floor. The envelope stays **frozen** (`schema_version: 1`) and golden
fixtures encode byte-for-byte as before.

### Added

- **Unknown-key round-trip** (message-envelope.md §4/§8, GR-5): `Decode` keeps unknown
  top-level and `meta` keys and `Encode` re-emits them verbatim after the known fields
  (sorted), so retry (`attempts++`), dead-lettering, redrive, outbox relay and SQS attempt
  reconciliation no longer drop a newer producer's keys. An envelope without unknown keys
  encodes exactly as before.
- **Forbidden-key warnings** (message-envelope.md §10, K-15): `timestamp`,
  `meta.max_retries`, `meta.attempts`, `meta.source` and `meta.ts` are dropped on decode
  (never re-emitted) and reported via the new `Envelope.Warnings()`; decode still succeeds.
- **`Releaser`** optional transport capability plus the `WithRetryBackoff` and
  `WithUnknownURNReleaseDelay` App options: a transport that implements it redelivers a
  retried / unknown-URN-released message in place after the backoff instead of
  re-publishing a copy.
- **sqs:** `Transport.Release` — contract §3 release/nack via
  `ChangeMessageVisibility(ReceiptHandle, VisibilityTimeout = backoff seconds)`, clamped to
  0–43200; the message is neither deleted nor re-sent and `ApproximateReceiveCount` stays
  the attempt counter. Uses the new optional `VisibilityAPI` client interface (the AWS
  client satisfies it; `API` is unchanged). Requires `sqs:ChangeMessageVisibility`.
  Every handler failure with attempts left, and every unknown-URN `release`, now goes
  through it; the default delay is **0 s** for both. If the call fails the message stays
  reserved (redelivered at visibility expiry) — the App never re-publishes a copy. Only a
  client without `ChangeMessageVisibility` (`ErrReleaseUnsupported`, which wraps the new
  core `babelqueue.ErrReleaseUnsupported`) keeps the old re-publish + delete path.
  **Poison-loop risk:** with the 0 s default a message that always fails is redelivered
  immediately until `WithMaxAttempts`; configure a `RedrivePolicy` (`maxReceiveCount`) on
  every SQS queue as a broker-side backstop and consider a non-zero `WithRetryBackoff`.
- **`ReceivedMessage.DeliveryCount`** (broker-native delivery count, 0 when unknown): the
  App floors `attempts` at `DeliveryCount − 1`, so the `WithMaxAttempts` bound and
  dead-lettering hold for an in-place release even when the body cannot carry the counter
  (e.g. it does not decode — such a message is dead-lettered after `WithMaxAttempts`
  deliveries instead of looping at 0 s). The SQS transport sets it from
  `ApproximateReceiveCount`.
- **`WithAckErrorHandler`** App option: reports a failed acknowledgement (e.g. an SQS
  `DeleteMessage` error after a successful handler) distinctly. An ack failure is never
  treated as a handler failure — the message is not retried, released or dead-lettered.
- **`WithReleaseErrorHandler`** App option: reports a failed in-place release (e.g. an
  SQS `ChangeMessageVisibility` `AccessDenied` when the IAM policy lacks
  `sqs:ChangeMessageVisibility`). The message still stays reserved and is redelivered at
  the queue's visibility timeout instead of `WithRetryBackoff`; the hook makes that
  timing change observable. `ErrReleaseUnsupported` is not reported (it selects the
  re-publish + ack fallback).
- **sqs:** the `sqs` module now requires core `v1.9.0` (it uses `Releaser`,
  `ErrReleaseUnsupported` and `DeliveryCount`); tag the core `v1.9.0` before `sqs/v1.9.0`.
- Conformance runners for the `roundtrip`, `data_shape`, `forbidden_keys` and
  `payload_schema_unicode` manifest sections.
- `.github/dependabot.yml` (weekly `gomod` per module + `github-actions`).

### Changed

- **Go 1.24 floor** (was 1.21) for the core, `sqs`, `amqp`, `redis`, `otel`,
  `idempotency-redis` and `idempotency-postgres`, and (was 1.23) for `azureservicebus`,
  `pulsar`, `kafka` and `machinery` — a module cannot declare a lower `go` directive than
  the core it requires. `artemis` stays at 1.25. CI matrix is now Go 1.24 / 1.25.
- A body that does not decode, or names no URN, is no longer released under the
  unknown-URN `StrategyRelease` (no handler can ever claim it, so the release looped
  forever): it takes the bounded `StrategyFail` path — retried up to `WithMaxAttempts`
  (floored by `DeliveryCount`), then dead-lettered (`reason: unknown_urn`) or dropped. The
  other strategies (`fail`, `delete`, `dead_letter`) are unchanged for such bodies.
  **Behaviour change for `StrategyRelease` users:** with `WithDeadLetter` off, "dropped"
  means the body is acked — on SQS permanently deleted (`DeleteMessage`) — once
  `WithMaxAttempts` is reached, so it no longer reaches the queue's broker-side
  `RedrivePolicy`/DLQ and nothing is logged. With `WithDeadLetter` on, the dead-lettered
  envelope is empty (no `job`) and the raw body is not preserved. If you relied on the
  broker DLQ keeping such bodies intact, set `WithMaxAttempts` above the queue's
  `maxReceiveCount` — this is App-wide, so it also routes every handler failure to the
  broker DLQ (raw, without a `dead_letter` block) instead of the App's `WithDeadLetter` queue.

### Fixed

- Decode no longer captures a key that differs from a known envelope key only in case
  (`"JOB"`, `"Attempts"`) as an unknown key — `encoding/json` already decoded it into the
  field, so it was re-emitted twice. Case variants of forbidden keys are warned and dropped.
- **sqs:** `visibilitySeconds` clamps before rounding, so an extreme backoff can no longer
  overflow to a negative `VisibilityTimeout`.
- **schema:** `minLength` counts Unicode code points (`utf8.RuneCountInString`), not
  bytes — a non-ASCII string no longer satisfies a minimum it is too short for.

## [1.8.0] - 2026-06-21

The new `gdpr` subpackage is the **runtime** half of GDPR sensitive-field governance
([ADR-0030](https://babelqueue.com)) — the registry already declares/audits
`x-gdpr-sensitive`; this enforces it on the wire. It lives in the **core** module
(zero-dependency, stdlib only, like `idempotency`, `schema` and `outbox`), so it ships
with every producer/consumer. The crypto is a caller-provided `Cipher` interface
(KMS/Vault/HSM/tokenisation); only a stdlib `AESGCMCipher` reference ships — **the core
pulls no crypto/KMS dependency (GR-7)**. The envelope stays **frozen**
(`schema_version: 1`): only the *values* of marked fields change (a sensitive value →
ciphertext string); `trace_id` is untouched and `data` stays pure JSON (GR-1/GR-3/GR-4).
This is the Go **reference** other SDKs mirror.

### Added
- **GDPR field-encryption helper** — a new `gdpr` subpackage in the **core** module
  (`github.com/babelqueue/babelqueue-go/gdpr`, zero-dependency) that encrypts the `data`
  fields a registry marked `x-gdpr-sensitive`, so PII never sits in cleartext on the
  broker ([ADR-0030](https://babelqueue.com)).
  - `gdpr.Cipher` — the encryption seam the **caller** binds to a KMS/Vault/HSM or a
    tokenisation service (`Encrypt(plaintext []byte) (string, error)` /
    `Decrypt(ciphertext string) ([]byte, error)`). The core defines it and pulls in **no**
    crypto dependency (GR-7).
  - `gdpr.AESGCMCipher` — a reference `Cipher` built only on the Go standard library
    (`crypto/aes` + `crypto/cipher` + `crypto/rand`): AES-256-GCM with a fresh random
    nonce per call, prepended and base64-encoded so it drops straight into a JSON string.
    The key is the caller's; a wrong-key/tampered `Decrypt` fails GCM authentication
    rather than returning corrupt plaintext.
  - `gdpr.Protect(data, schema, cipher)` / `gdpr.Unprotect(data, schema, cipher)` —
    standalone, opt-in producer/consumer helpers that encrypt/decrypt each
    `x-gdpr-sensitive` leaf **in place**. The sensitive paths come from the **same**
    per-URN `schema.Schema` the validation path loads (`schema.Schema.SensitivePaths`),
    covering nested objects (`profile.full_name`) and array items (`addresses[].line`);
    an absent field is skipped, not an error. A wrong-key `Unprotect` returns
    `gdpr.ErrDecrypt` so the message takes the retry / dead-letter path.
  - `schema.Schema` now parses the `x-gdpr-sensitive` extension keyword (boolean `true`
    or a string category) and exposes `SensitivePaths()` — additive and
    **validation-neutral**: the keyword never makes a value valid or invalid, mirroring
    `babelqueue-registry`'s model, so annotating a schema is never a breaking change (GR-1).

    The envelope is unchanged (`schema_version: 1`); this is purely additive (GR-6). The
    encrypted value is a JSON string, so `data` stays pure JSON (GR-3) and `trace_id` is
    preserved (GR-4).

The new `…/asynq` and `…/machinery` modules are published as the Go submodule tags
`asynq/v1.0.0` and `machinery/v1.0.0`
(`go get github.com/babelqueue/babelqueue-go/{asynq,machinery}`); the core and other
transport modules are unchanged. asynq **requires Go 1.24+** (its floor); machinery floors at
Go 1.23.

The new `…/idempotency-postgres` and `…/idempotency-redis` modules are persistent
[`idempotency.Store`](idempotency) backends in their own submodules (own `go.mod`,
`replace`-based on the core like the transport submodules) — the **core stays
zero-dependency (GR-7)**; a database/Redis driver is pulled in only if you import them.
Both floor at **Go 1.21** (the core's floor): postgres on `database/sql` + pgx
`v5.7.0`, redis on the same `go-redis/v9` the `…/redis` transport uses.

The new `outbox` subpackage is the Go port of the PHP `BabelQueue\Outbox` helper
([ADR-0029](https://babelqueue.com)) — a transactional outbox in the **core** module
(zero-dependency, stdlib only, like `idempotency` and `schema`), so it ships with every
producer. The `Store` is an interface the caller binds to their own DB; only an
in-memory reference ships (**no DB driver in the core, GR-7**). The envelope is unchanged
(`schema_version: 1`); this is purely additive.

### Added
- **transactional outbox helper** — a new `outbox` subpackage in the **core** module
  (`github.com/babelqueue/babelqueue-go/outbox`, zero-dependency) that removes the
  producer dual write ([ADR-0029](https://babelqueue.com)): the message is persisted into
  the same database, in the same transaction, as the business write — so it commits or
  rolls back atomically with it — and a separate relay publishes the durable rows
  afterwards. The Go mirror of the PHP `BabelQueue\Outbox` helper and the producer-side
  counterpart to the consumer-side `idempotency` package.
  - `outbox.Store` — the persistence contract the **caller** binds to their own DB
    (`Save(encoded, queue) (id, err)`, `FetchUnpublished(limit)`, `MarkPublished(ids)`,
    `MarkFailed(id, reason)`). The core defines it and pulls in **no** DB driver (GR-7);
    `FetchUnpublished` SHOULD lock/claim rows (`FOR UPDATE SKIP LOCKED`) in a concurrent
    adapter — documented as the adapter's job, not the in-memory reference's.
  - `outbox.Outbox.Write(env)` — encodes via the **frozen** envelope codec (bytes stored
    verbatim, GR-1), captures the target queue from `meta.queue` (else `"default"`), and
    delegates to `Store.Save`. It does **not** begin/commit anything — **the caller owns
    the transaction boundary**, which is the whole point.
  - `outbox.Relay` — `Flush(ctx)` publishes one batch through the frozen `Transport`
    seam, marking each row published only **after** publish returns, or failed (caught,
    `MarkFailed`, left pending) with a bounded linear backoff (injectable sleeper); one
    poison row never blocks the batch. `Drain(ctx, maxPasses)` loops `Flush` until a pass
    makes no progress (a safety ceiling). It publishes the **stored bytes verbatim** —
    never decoding/rebuilding the envelope — so `trace_id` is preserved end-to-end (GR-4)
    and cross-SDK parity holds (GR-5).
  - `outbox.InMemoryStore` — a process-local reference `Store` for tests / single-process
    demos (no real transaction; use a DB-backed adapter in production).

    The envelope is unchanged (`schema_version: 1`); this is purely additive (GR-6).
- **persistent idempotency stores (Postgres + Redis)** — two new modules implementing
  the **unchanged** core `idempotency.Store` interface ([ADR-0022](https://babelqueue.com)),
  so a fleet of consumers shares one dedupe record keyed on the envelope's `meta.id`
  instead of every worker keeping its own in-memory set:
  - `…/idempotency-postgres` (`github.com/babelqueue/babelqueue-go/idempotency-postgres`) —
    over `database/sql` (pgx driver). The atomic claim is
    `INSERT … ON CONFLICT (message_id) DO NOTHING/UPDATE … RETURNING` on the table's
    primary key: exactly one of N concurrent inserts wins (RETURNING proves it), a
    duplicate hits the conflict, and an expired row is re-claimed atomically by the
    `DO UPDATE … WHERE expires_at <= now()` branch. DDL ships as `schema.sql` and via
    `Store.Migrate(ctx)`. `New(ctx, dsn)` owns the pool; `NewWithDB(db)` borrows one;
    `WithTable`/`WithTTL` configure namespace and expiry.
  - `…/idempotency-redis` (`github.com/babelqueue/babelqueue-go/idempotency-redis`) —
    reuses the `go-redis` client the `…/redis` transport uses. The atomic claim is
    `SET key value NX PX <ttl>`: Redis evaluates `NX` single-threaded so exactly one
    `SET` creates the key, duplicates see it present, and Redis expires it natively via
    `PX`. `New(url)` owns the client; `NewWithClient(client)` borrows one;
    `WithPrefix`/`WithTTL` configure namespace and expiry.
  - Both add a non-interface `Claim(ctx, id) (bool, error)` exposing the race result
    (`true` = first delivery / won, `false` = duplicate / parked); `Remember` delegates
    to `Claim` and discards the bool, so `idempotency.Wrap` accepts either store
    unchanged. Unit tests are DB/broker-free (Postgres via `go-sqlmock`, Redis via a fake
    client seam); integration tests prove concurrent claims serialize, duplicates are
    rejected and TTL expiry reclaims, skipping cleanly without `BABELQUEUE_TEST_PG` /
    `BABELQUEUE_TEST_REDIS`. The envelope is unchanged (`schema_version: 1`); these are
    purely additive.
- **machinery adapter** — new `…/machinery` module
  (`github.com/babelqueue/babelqueue-go/machinery`), a framework adapter over the Redis/AMQP-backed
  [machinery](https://github.com/RichardKnop/machinery) task queue (not a new broker binding — its
  storage is Redis/AMQP, [§1/§2](https://babelqueue.com)); the sibling of the `…/asynq` module.
  machinery is **argument-based**, so the envelope URN (`job`) is the task `Name` (machinery routes
  on it like every BabelQueue consumer) and a single string `Arg` carries the canonical envelope
  JSON byte-for-byte (no wrapping, no added fields). Produce:
  `NewProducer(server).Dispatch(ctx, urn, data, …)` (and `Send` for a pre-built envelope);
  `Signature`/`SignatureFor` expose the `*tasks.Signature` for setting machinery-native fields
  (`RetryCount`, `ETA`, `RoutingKey`). Consume: `Register(server, urn, handler)` registers the
  handler under the URN as the task name, decoding the envelope arg and rejecting an unacceptable
  envelope with `ErrNotAccepted`; `Bind`/`Envelope` expose the lower-level conversions. Unit- and
  conformance-tested against fake `Sender`/`Registrar` seams (no broker, no network). The envelope
  is unchanged (`schema_version: 1`); machinery is purely additive. Ships as a per-SDK MINOR.
- **asynq adapter** — new `…/asynq` module (`github.com/babelqueue/babelqueue-go/asynq`),
  a framework adapter over the Redis-backed [asynq](https://github.com/hibiken/asynq) task
  queue (not a new broker binding — asynq's storage is Redis, [§1](https://babelqueue.com)).
  The canonical envelope JSON is the asynq task `Payload` byte-for-byte (no wrapping, no added
  fields), and the envelope URN (`job`) is the asynq task `TypeName`, so asynq routes by URN
  like every BabelQueue consumer. Produce: `NewProducer(client).Dispatch(ctx, urn, data, …)`
  (and `Enqueue` for a pre-built envelope), with envelope options (`WithQueue`, `WithTraceID`)
  and asynq task options (`MaxRetry`, `ProcessIn`, …) mixed freely — distinguished by type.
  Consume: `Register(mux, urn, handler)` routes by URN on an `*asynq.ServeMux`, decoding the
  payload and rejecting an unacceptable envelope with `ErrNotAccepted`; `Bind`/`Task`/`Envelope`
  expose the lower-level conversions. Unit- and conformance-tested against a fake `Enqueuer`
  seam (no Redis, no network). The envelope is unchanged (`schema_version: 1`); asynq is purely
  additive. Ships as a per-SDK MINOR.

## [1.2.0] - 2026-06-13

The new `…/azureservicebus` module is published as the Go submodule tag
`azureservicebus/v1.0.0` (`go get github.com/babelqueue/babelqueue-go/azureservicebus`); the
core, `redis`, `amqp` and `sqs` modules are unchanged. **Requires Go 1.23+** (the Azure SDK floor).

### Added
- **Azure Service Bus transport** — new `…/azureservicebus` module
  (`github.com/babelqueue/babelqueue-go/azureservicebus`), a `babelqueue.Transport` over the
  official Azure SDK (`azure-sdk-for-go/.../azservicebus`). Implements
  [§4 of the broker-bindings contract](https://babelqueue.com/docs/spec/1.x/broker-bindings#azure-service-bus):
  the canonical envelope is the message `Body`, projected onto native fields (`Subject` = URN,
  `CorrelationID` = `trace_id`, `MessageID` = `meta.id`) plus the `bq-` application properties;
  PeekLock reserve → `CompleteMessage` ack; `attempts` reconciled to
  `max(body, DeliveryCount − 1)`. Options: `WithConnectionString`, `WithAzureClient`,
  `WithClient`, `WithMaxWaitTime`. Unit-tested against fake senders/receivers (no Azure, no
  network). The envelope is unchanged (`schema_version: 1`); ASB is purely additive. Ships as a
  per-SDK MINOR.

## [1.1.0] - 2026-06-12

The new `…/sqs` module is published as the Go submodule tag `sqs/v1.0.0`
(`go get github.com/babelqueue/babelqueue-go/sqs`); the core, `redis` and `amqp`
modules are unchanged at `v1.0.0`.

### Added
- **Amazon SQS transport** — new `…/sqs` module (`github.com/babelqueue/babelqueue-go/sqs`),
  a `babelqueue.Transport` over the official AWS SDK (`aws-sdk-go-v2`). Implements
  [§3 of the broker-bindings contract](https://babelqueue.com): the canonical
  envelope is the `MessageBody`, projected onto native `MessageAttributes`
  (`bq-job`/`bq-trace-id`/`bq-message-id`/`bq-schema-version`/`bq-source-lang`/`bq-created-at`);
  visibility-timeout reserve → `DeleteMessage` ack; `attempts` reconciled to
  `ApproximateReceiveCount − 1` (never lowering a runtime-incremented count). Options:
  `WithRegion`, `WithEndpoint` (LocalStack/ElasticMQ), `WithQueueURLPrefix`,
  `WithWaitTimeSeconds`, `WithVisibilityTimeout`, `WithFIFO`, `WithMessageGroupID`,
  `WithContentDedup`, `WithClient`. Unit-tested against a fake SQS client (≈90%);
  `-tags=integration` runs a LocalStack round-trip (covers the AWS config path). The
  envelope is unchanged (`schema_version: 1`); SQS is purely additive. Ships as a
  per-SDK MINOR.

## [1.0.0] - 2026-06-07

**1.0.0 — the public API is now SemVer-stable**: breaking changes require a MAJOR,
following the deprecation policy. The wire envelope is unchanged
(`schema_version: 1`). The `…/redis` and `…/amqp` transport modules are released as
`v1.0.0` alongside and now require the core at `v1.0.0`. Full reference at
[babelqueue.com](https://babelqueue.com).

### Internal
- CI adds **staticcheck** (core + `redis`/`amqp` modules) and a **>=90% core
  coverage gate** (`scripts/check-coverage.sh`, currently 92%); added runtime
  tests covering `Consume`/`Run`, the dead-letter options and the unknown-URN
  strategies.
- **GR-8 latency benchmark** (`bench_test.go`): `BenchmarkEnvelopeRoundTrip` /
  `BenchmarkBarePayloadJSON` plus `TestCodecOverheadWithinBudget`, which asserts the
  envelope encode/decode path adds **≤2%** over plain-JSON serialization vs a
  conservative 750µs broker round-trip (measured ~0.3%; corroborated at ~1.4% over a
  live loopback Redis round-trip).

## [0.2.0] - 2026-06-06

### Added
- **Runtime** — `App` (`NewApp`) with `Handle`, `Publish`, `Consume`/`Run` and a
  bounded `Drain`. Routes by URN over the canonical envelope; attempts-based
  retry → opt-in dead-letter queue; unknown-URN strategies
  (`fail`/`delete`/`release`/`dead_letter`). Options: `WithDefaultQueue`,
  `WithMaxAttempts`, `WithUnknownURNStrategy`, `WithDeadLetter`,
  `WithDeadLetterQueue`, `WithDeadLetterSuffix`, `WithPollTimeout`.
- **Transport** abstraction — `Transport` interface + `ReceivedMessage`, with an
  in-process `InMemoryTransport`. The runtime stays **zero-dependency**; broker
  drivers ship as separate modules:
  - `github.com/babelqueue/babelqueue-go/redis` — Redis transport (reliable
    BLMOVE + processing list), on `go-redis`.
  - `github.com/babelqueue/babelqueue-go/amqp` — RabbitMQ transport (durable
    queue, persistent delivery, contract AMQP properties, `basic.get` + manual
    ack), on `amqp091-go`.

### Notes
- The core module remains zero-dependency; only the `redis`/`amqp` submodules
  pull a broker driver.

## [0.1.0] - 2026-06-06

### Added
- `Envelope` / `Meta` types and `Make`, `Encode`, `Decode` — build, render and
  parse the canonical `{job, trace_id, data, meta, attempts}` envelope
  (`schema_version` 1). The single Go implementation of the wire format.
- `Encode` produces compact UTF-8 JSON with HTML escaping disabled — the canonical
  wire form (envelope frame byte-identical to the PHP and Python cores; `data` key
  order follows `encoding/json`, JSON-insignificant).
- `Envelope.URN()` — resolve the URN (`job`, accepting `urn` as an inbound alias).
- `Envelope.Accepts()` — consumer-side validation (rejects empty URN, unsupported
  `meta.schema_version`, blank `trace_id`, missing `data`).
- `Make` options `WithQueue` and `WithTraceID` (trace continuation).
- `Annotate` / `DeadLetter` — additive `dead_letter` block builder.
- `StrategyFail` / `StrategyDelete` / `StrategyRelease` / `StrategyDeadLetter`
  unknown-URN strategy constants; `ErrEmptyURN` / `ErrUnknownURN`.
- Shared cross-SDK **conformance suite** under `testdata/conformance/` (vendored
  from the canonical `conformance/` set) plus a `TestConformance` runner.

### Notes
- Pre-1.0: the public API may change before the `1.0.0` tag.
- **Zero dependencies** (standard library only); Go `>=1.21`.

[Unreleased]: https://github.com/BabelQueue/babelqueue-go/compare/v1.21.0...HEAD
[1.21.0]: https://github.com/BabelQueue/babelqueue-go/compare/v1.20.0...v1.21.0
[1.20.0, amqp 1.3.0, artemis 1.4.0, asynq 1.1.0, azureservicebus 1.5.0, idempotency-postgres 1.1.0, idempotency-redis 1.1.0, kafka 1.7.0, machinery 1.2.0, otel 0.5.0, pulsar 1.6.0, redis 1.5.0, sqs 1.13.0]: https://github.com/BabelQueue/babelqueue-go/compare/v1.19.0...v1.20.0
[1.19.0, kafka 1.6.0, pulsar 1.5.0, artemis 1.3.0, azureservicebus 1.4.0, otel 0.4.0]: https://github.com/BabelQueue/babelqueue-go/compare/v1.18.0...v1.19.0
[1.18.0, sqs 1.12.0, azureservicebus 1.3.0]: https://github.com/BabelQueue/babelqueue-go/compare/v1.17.0...v1.18.0
[1.17.0]: https://github.com/BabelQueue/babelqueue-go/compare/v1.16.0...v1.17.0
[1.16.0]: https://github.com/BabelQueue/babelqueue-go/compare/v1.15.0...v1.16.0
[1.15.0]: https://github.com/BabelQueue/babelqueue-go/compare/v1.14.0...v1.15.0
[1.14.0]: https://github.com/BabelQueue/babelqueue-go/compare/v1.13.0...v1.14.0
[1.13.0]: https://github.com/BabelQueue/babelqueue-go/compare/v1.12.0...v1.13.0
[1.12.0]: https://github.com/BabelQueue/babelqueue-go/compare/v1.11.1...v1.12.0
[1.11.1]: https://github.com/BabelQueue/babelqueue-go/compare/v1.11.0...v1.11.1
[1.11.0]: https://github.com/BabelQueue/babelqueue-go/compare/v1.10.0...v1.11.0
[1.10.0]: https://github.com/BabelQueue/babelqueue-go/compare/v1.9.0...v1.10.0
[1.9.0]: https://github.com/BabelQueue/babelqueue-go/compare/v1.8.0...v1.9.0
[1.8.0]: https://github.com/BabelQueue/babelqueue-go/compare/v1.7.0...v1.8.0
[1.2.0]: https://github.com/BabelQueue/babelqueue-go/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/BabelQueue/babelqueue-go/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/BabelQueue/babelqueue-go/compare/v0.2.0...v1.0.0
[0.2.0]: https://github.com/BabelQueue/babelqueue-go/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/BabelQueue/babelqueue-go/releases/tag/v0.1.0
