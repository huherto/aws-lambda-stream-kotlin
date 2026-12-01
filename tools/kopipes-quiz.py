#!/usr/bin/env python3
"""
kopipes quiz: learn this codebase one question at a time.

    python3 tools/kopipes-quiz.py            # menu
    python3 tools/kopipes-quiz.py --quick    # 10 random questions, no menu
    python3 tools/kopipes-quiz.py --reset    # forget progress

Progress (best score, missed and mastered questions) lives in ~/.kopipes-quiz.json.
Missed questions come back first next time, until you get them right twice in a row.
Standard library only. Set NO_COLOR=1 to turn colors off.
"""
import json
import os
import random
import sys
import textwrap
from dataclasses import dataclass, field

# ───────────────────────────── terminal bits ─────────────────────────────

USE_COLOR = sys.stdout.isatty() and not os.environ.get("NO_COLOR")


def c(text, code):
    return f"\033[{code}m{text}\033[0m" if USE_COLOR else text


def bold(t): return c(t, "1")
def dim(t): return c(t, "2")
def green(t): return c(t, "32")
def red(t): return c(t, "31")
def yellow(t): return c(t, "33")
def cyan(t): return c(t, "36")
def magenta(t): return c(t, "35")


WIDTH = 92


def wrap(text, indent=""):
    out = []
    for para in text.strip().split("\n"):
        out.append(textwrap.fill(para, WIDTH, initial_indent=indent, subsequent_indent=indent) if para else "")
    return "\n".join(out)


def ask(prompt):
    try:
        return input(prompt).strip().lower()
    except (EOFError, KeyboardInterrupt):
        print("\n" + dim("Bye! Your progress is saved."))
        sys.exit(0)


# ───────────────────────────── questions ─────────────────────────────


@dataclass
class Q:
    id: str
    chapter: str
    prompt: str
    choices: list          # the FIRST choice is the right one; they're shuffled on screen
    explain: str
    see: str
    code: str = ""
    hint: str = ""
    boss: bool = False     # "spot the bug" questions


CHAPTERS = {
    "big":   "🗺️  The Big Picture",
    "flav":  "🍦 Pipeline Flavors",
    "fault": "🧯 Faults & Retries",
    "idem":  "🔁 Idempotence & Order",
    "dead":  "⏰ Deadlines",
    "wire":  "🔌 Wiring",
    "edge":  "🧳 Claim Checks, Encryption, Lake & Replay",
    "obs":   "📈 Observability & Health",
}

QUESTIONS = [
    # ─── The big picture ───
    Q("big-adapter", "big",
      "A Kinesis batch arrives at your Lambda. What turns each record into a `UnitOfWork`?",
      ["An adapter, such as `KinesisAdapter`, decoding the payload with your `EventCodec`",
       "The `PipelineAssembler`, before handing records to pipelines",
       "Each pipeline flavor, in its `connect` method",
       "The `FaultManager`, which wraps every record"],
      "Adapters (`io.kopipes.aws.from`) turn a Lambda input into a `Flow<UnitOfWork>`. The original record stays "
      "in the unit of work, which is what makes fault snapshots and resubmission possible.",
      "docs/Concepts.md › The flow of a batch", hint="It lives in the `from` package."),
    Q("big-assembler", "big",
      "You register three pipelines with one `PipelineAssembler`. Which event does each pipeline see?",
      ["All of them: each gets the same flow and picks what it wants with `eventFilter(...)`",
       "A third of the batch each, round-robin",
       "Only events whose `type` matches the pipeline id",
       "Whatever the previous pipeline emitted, like a chain"],
      "The assembler fans the same flow out to every pipeline. Filtering is per pipeline: by class, type name, "
      "regex or content (see `EventFilters`). At the end the assembler flushes the faults.",
      "docs/Pipelines.md, core PipelineAssembler.kt"),
    Q("big-record", "big",
      "What should `UnitOfWork.record` hold?",
      ["An instance of `RawRecord`",
       "The decoded `Event`",
       "A `Map<String, Any?>` of the JSON payload",
       "Nothing: it's only used in tests"],
      "AGENTS.md: `UnitOfWork.record` should be a `RawRecord`, so the unit of work can be serialized in snapshots "
      "(faults) and the original record sent back by the resubmit tool. The decoded event is `uow.event`.",
      "AGENTS.md › Serialization; core RawRecord.kt"),
    Q("big-spring", "big",
      "Which statement about module dependencies is true?",
      ["`cdk` depends only on the CDK, never on `core` or `aws`",
       "`aws` may use Spring for dependency injection",
       "`core` depends on `aws` for the default publisher",
       "`cdk` reuses `AwsEnvironmentConfig` to name env vars"],
      "`core` and `aws` stay Spring-free (Spring lives in `spring`). `cdk` is independent: the env var names it "
      "sets are checked against `AwsEnvironmentConfig` in *its tests*, not by depending on it.",
      "AGENTS.md; cdk/src/test/.../EnvVarsTest.kt"),
    Q("big-env", "big",
      "You need a new setting `FOO_TIMEOUT` from the environment. Where does the `System.getenv` belong?",
      ["In `EnvironmentConfig` / `AwsEnvironmentConfig`, and components get it from there",
       "In the component that needs it, in a companion object",
       "In a new `Settings` singleton, so everyone can reach it",
       "In the CDK construct, which passes it as a JVM system property"],
      "No global state: no registries, no singletons, no env var reads outside `EnvironmentConfig`. Components "
      "receive their configuration through the constructor, usually via the context.",
      "AGENTS.md; core EnvironmentConfig.kt"),
    Q("big-control", "big",
      "A *control service* is usually two functions. Which pairing is right?",
      ["listener → `CollectPipeline`; trigger → `CorrelatePipeline` + `EvaluatePipeline`",
       "listener → `EvaluatePipeline`; trigger → `CollectPipeline`",
       "listener → `MaterializePipeline`; trigger → `CdcPipeline`",
       "a single function running `ActionPipeline`"],
      "The listener only records what it heard (collect). The trigger reacts to the events table's stream: correlate "
      "by key, then evaluate rules. Materialize + CDC is the BFF's shape.",
      "docs/Concepts.md › A service is a few functions and a table"),
    Q("big-write-first", "big",
      "\"Write first, act later\" means…",
      ["A service never acts on a fact it hasn't saved; a trigger reacts to the table's stream",
       "Always write logs before calling AWS",
       "Publish an event first, then update the database",
       "Batch writes until the Lambda is about to time out"],
      "Saving first makes reactions replayable and idempotent: a redelivered record writes the same item, and the "
      "stream fires the trigger once per insert.",
      "docs/Concepts.md › Why it's built this way"),
    Q("big-gateways", "big",
      "Match the gateway: an **egress** gateway (internal events → calls to an outside system) uses…",
      ["`ActionPipeline`", "`TranslatePipeline`", "`CdcPipeline`", "`UpdatePipeline`"],
      "Egress = `ActionPipeline` (call out; maybe emit events for outright refusals). Ingress = `TranslatePipeline` "
      "(outside record → internal events). Together they're the anti-corruption layer (ESG).",
      "docs/Pipelines.md › Choosing a flavor"),

    # ─── Flavors ───
    Q("flav-collect-key", "flav",
      "`CollectPipeline` saves event `ev-001` about `thing-005`. What are its `pk` and `sk`?",
      ["pk = `ev-001`, sk = `EVENT`",
       "pk = `thing-005`, sk = `ev-001`",
       "pk = `thing-005`, sk = `EVENT`",
       "pk = `ev-001`, sk = `thing-005`"],
      "Collect keys on the event id (a redelivery overwrites the same item) and stores the correlation key in `data`. "
      "pk=`thing-005`, sk=`ev-001` is what *correlate* writes later.",
      "docs/EventsMicrostore.md › Collection", hint="Collect doesn't group anything yet."),
    Q("flav-correl-key", "flav",
      "And what does `CorrelatePipeline` write for that same event?",
      ["pk = `thing-005` (correlation key), sk = `ev-001`, discriminator `CORREL`",
       "pk = `ev-001`, sk = `CORREL`",
       "An update to the collected item, adding `correlated = true`",
       "Nothing: it only publishes to the bus"],
      "Correlation saves the event again under its correlation key, so a rule can query everything heard for "
      "`thing-005` with one partition query.",
      "docs/EventsMicrostore.md › Correlation"),
    Q("flav-ttl", "flav",
      "Collected items expire after how many days by default?",
      ["33", "7", "30", "365"],
      "`CollectPipeline.DEFAULT_TTL_DAYS`; change it with `ttlDays`. The microstore is a sliding window, not an "
      "archive: that's the event lake's job.",
      "core/.../flavors/CollectPipeline.kt"),
    Q("flav-one-per-key", "flav",
      "`EvaluatePipeline` with id `complete` and `.oneEventPerCorrelationKey()` emits for payment `p-7`. The emitted "
      "event's id is…",
      ["`p-7.complete`", "a fresh UUID", "the triggering event's id", "`complete-<sequenceNumber>`"],
      "`<key>.<pipeline id>`: deterministic, so a rule that fires again (replay, redelivery) emits the *same* "
      "event and consumers drop the repeat. `emittedEventId { ... }` gives you full control.",
      "docs/Pipelines.md › Evaluate; docs/Idempotence.md"),
    Q("flav-materialize-self", "flav",
      "Why does `MaterializePipeline` skip items whose `pipelineId` is its own id?",
      ["So it can listen to its own table's stream without reacting to its own writes",
       "Because those items are already encrypted",
       "To save DynamoDB write capacity on retries",
       "It doesn't; it skips items from *other* pipelines"],
      "Without it, a pipeline reading its own table's stream would loop forever on its own writes.",
      "docs/Pipelines.md › Materialize"),
    Q("flav-update-empty", "flav",
      "In `UpdatePipeline`, `toQuery` finds **no** entities. What happens?",
      ["`toUpdate` runs once with `uow.entity == null`",
       "Nothing: the unit of work is dropped",
       "A fault: the query must find something",
       "The pipeline retries the query with backoff"],
      "Same as when there's no `toQuery` at all. That's how one pipeline can both create and fan-out-update.",
      "docs/Pipelines.md › Update"),
    Q("flav-setifmissing", "flav",
      "An `EntityStore.Update` puts `at_PAYMENT_SUBMITTED` in `setIfMissing`. The same event arrives twice. Result?",
      ["The first value is kept; the repeat changes nothing",
       "The second value overwrites the first",
       "The second write fails with a conditional check fault",
       "Both values are stored as a list"],
      "`setIfMissing` = `if_not_exists`. Also: `set`, `add` (counters), `remove`, and `onlyIfNewer = \"timestamp\"` "
      "so a late or replayed event can't overwrite newer state.",
      "docs/Pipelines.md › Materialize / Update; core EntityStore.kt"),
    Q("flav-modules", "flav",
      "Which two flavors live in `aws` rather than `core`?",
      ["`CdcPipeline` and `MaterializeS3Pipeline`",
       "`CollectPipeline` and `CorrelatePipeline`",
       "`MaterializePipeline` and `UpdatePipeline`",
       "`EvaluatePipeline` and `ActionPipeline`"],
      "They're tied to DynamoDB streams and S3. Materialize and Update recently moved to `core` behind the "
      "`EntityStore` interface (see the last two commits!), with `DynamoDbEntityStore` in `aws` and "
      "`EntityStoreInMemory` for tests.",
      "docs/Pipelines.md; git log"),
    Q("flav-evaluate-modes", "flav",
      "What's the difference between `onCorrelated()` and `onExpired()` on an `EvaluatePipeline`?",
      ["`onCorrelated()` reacts to correlation items; `onExpired()` only to deadlines removed by TTL",
       "`onCorrelated()` runs synchronously; `onExpired()` runs on a schedule",
       "`onExpired()` deletes stale events from the microstore",
       "They're aliases kept for backward compatibility"],
      "A rule judges either what's been heard (once per correlated event) or what *didn't* happen in time.",
      "docs/Pipelines.md › Evaluate; docs/Deadlines.md"),

    # ─── Faults ───
    Q("fault-basic", "fault",
      "One unit of work in a 100-record batch throws a (non-retryable) `IllegalStateException`. What happens?",
      ["It becomes a `FaultEvent` with a snapshot; the other 99 carry on",
       "The whole batch fails and Lambda retries it",
       "The record is silently dropped and logged",
       "The pipeline stops; remaining records wait for the next invocation"],
      "One bad record doesn't block the shard. The fault carries the error, the unit of work and its original record, "
      "and is published at the end of the batch (`flushFaults`).",
      "docs/FaultResubmission.md; core FaultManager.kt"),
    Q("fault-retry", "fault",
      "`STREAM_RETRY_ENABLED=true` and DynamoDB throttles. With an `isRetryable` that says yes, what happens?",
      ["`redirectFailure` rethrows, the batch fails, and the stream delivers it again",
       "It becomes a fault, like any other error",
       "The FaultManager sleeps and retries the item in place forever",
       "The record is sent to an SQS dead-letter queue"],
      "Retryable errors (throttling, \"the answer came before the request\") shouldn't need a human. With "
      "`ITEM_LEVEL_RETRY_ENABLED` too, only that item is queued for retry (`pollRetryableItems`).",
      "core FaultManager.kt › redirectFailure"),
    Q("fault-default", "fault",
      "A bare `FaultManager(...)` with no `isRetryable` argument considers which errors retryable?",
      ["None: the default is `{ false }`",
       "All `IOException`s",
       "Every AWS SDK exception",
       "Anything whose message contains \"throttl\""],
      "The core is AWS-agnostic. It's `AwsKopipesContext`'s default fault manager that marks AWS throttling "
      "errors as retryable.",
      "core FaultManager.kt; docs/Wiring.md › The context"),
    Q("fault-dlq", "fault",
      "In kopipes, what plays the role of the dead-letter queue?",
      ["The event hub: faults are events on the bus, stored by a fault monitor in S3",
       "An SQS queue per Lambda",
       "Lambda's on-failure destination",
       "The events microstore, with `discriminator = FAULT`"],
      "\"The event hub becomes the dead-letter queue\" (the book, Ch. 4). The fault monitor stores faults; the "
      "resubmit tool sends the records back once the bug is fixed.",
      "docs/FaultResubmission.md › Why faults instead of retries"),
    Q("fault-target", "fault",
      "How does `resubmit-events` know which Lambda to send a faulted record back to?",
      ["The `functionname` tag in the `FaultEvent`",
       "You pass `FUNCTION_NAME` for each fault",
       "From the S3 key of the stored fault",
       "It sends to every listener in the subsystem"],
      "Faults carry `tags.functionname` and `tags.pipeline`. Contrast with replay, where *you* name the one function.",
      "docs/FaultResubmission.md › The Resubmit Tool"),
    Q("fault-abort", "fault",
      "A withdrawal is refused for insufficient funds. Is that a fault?",
      ["No: it's an abort event, a domain event (`WITHDRAWAL_FAILED`) the process compensates",
       "Yes: any failed step is a `FaultEvent`",
       "Yes, but only if `STREAM_RETRY_ENABLED` is off",
       "No: it's dropped, since nothing went wrong technically"],
      "Faults are for the unexpected (bad data, bugs) and go to an operator. Abort events are expected business "
      "outcomes, handled by evaluate rules.",
      "docs/Events.md › Fault events and abort events"),

    # ─── Idempotence ───
    Q("idem-why", "idem",
      "Which of these can hand a function an event it has already seen?",
      ["All of them: Lambda retries, replays, resubmitted faults, publishing retries, regional failover",
       "Only replays",
       "Only Lambda retries",
       "None, if `PARALLEL=1`"],
      "Streams are at-least-once and not reliably ordered. Every consumer must give the same result anyway.",
      "docs/Idempotence.md › Where duplicates and disorder come from"),
    Q("idem-replay-id", "idem",
      "An `EvaluatePipeline` has neither `oneEventPerCorrelationKey()` nor `emittedEventId`. You replay last week. "
      "What goes wrong?",
      ["Emitted ids come from the stream record, which a replay changes, so consumers see \"new\" duplicate events",
       "Nothing: kopipes dedupes by content hash",
       "The replay fails: evaluate pipelines require deterministic ids",
       "The emitted events have null ids"],
      "Deterministic ids are what make rules safe to fire twice.",
      "docs/Idempotence.md › Deterministic identifiers"),
    Q("idem-correlated-order", "idem",
      "In what order is `uow.correlated`?",
      ["Key order (by sort key / event id), not time order: sort by `timestamp` if order matters",
       "Arrival order",
       "Newest first, by timestamp",
       "Random: DynamoDB doesn't order partitions"],
      "Judge by what is *present* rather than what arrived last, e.g. "
      "`events.any { it is FundsWithdrawn } && events.none { it is WithdrawalFailed }`.",
      "docs/Idempotence.md › Collate before you decide"),
    Q("idem-iol", "idem",
      "\"Inverse optimistic locking\" uses which DynamoDB condition?",
      ["`attribute_not_exists(#timestamp) OR #timestamp < :timestamp`",
       "`attribute_exists(pk)`",
       "`#version = :expectedVersion`",
       "`#timestamp >= :timestamp`"],
      "Keep the newest event's timestamp and drop older updates. The connector treats a failed condition as "
      "\"nothing to do\", not an error, so stale events vanish quietly. `pkCondition()` is the insert-once variant.",
      "docs/Idempotence.md › Inverse optimistic locking"),
    Q("idem-latch", "idem",
      "Two systems sync both ways. What stops a listener's write from being published back, forever?",
      ["Latching: the listener sets `latched = true`, and `CdcPipeline` skips latched rows",
       "A TTL on every row",
       "A circuit breaker that opens after 3 echoes",
       "Comparing event ids in the BFF's API"],
      "A user's own command clears the latch, so real changes still publish. See `aws/.../filters/filters.kt`.",
      "docs/Idempotence.md › Latching"),
    Q("idem-ids", "idem",
      "Where should a new entity's id come from?",
      ["The client or the command: a UUID chosen up front, a `PUT` rather than a `POST`",
       "An atomic counter in DynamoDB",
       "The Kinesis sequence number",
       "`System.currentTimeMillis()` in the handler"],
      "A retry would advance a counter and create a twin. A client-chosen id makes the retry the same write.",
      "docs/Idempotence.md › Deterministic identifiers"),

    # ─── Deadlines ───
    Q("dead-how", "dead",
      "How does kopipes notice that a step got no answer in time?",
      ["A correlate item with `expire = true` and a `ttl`; DynamoDB TTL deletes it, and the REMOVE on the stream "
       "becomes an *expired* event",
       "A CloudWatch scheduled rule polls the microstore every minute",
       "A Step Functions wait state",
       "A coroutine `delay()` in the trigger Lambda"],
      "No timers, no schedulers: just the events table and TTL. `DynamodbAdapter` marks the removal as expired "
      "(`TableChangeEvent.isExpired()`).",
      "docs/Deadlines.md › How it works"),
    Q("dead-partition", "dead",
      "With `.correlationKeySuffix(\"deposit-deadline\")`, the deadline item for `p-7` lives in partition…",
      ["`p-7.deposit-deadline`, and the expiry rule queries `p-7` (no suffix) to see what was heard",
       "`p-7`, alongside the other correlated events",
       "`deposit-deadline`, shared by all payments",
       "`DEADLINE#p-7`"],
      "A side partition, so starting a clock never triggers the main rules; the expiry rule still looks at the full "
      "story under the main key.",
      "docs/Deadlines.md"),
    Q("dead-timing", "dead",
      "A deadline's guarantee is best summarised as…",
      ["Never early, sometimes late (TTL may take minutes, AWS allows up to a couple of days)",
       "Exact to the second",
       "Within 5 minutes, either way",
       "Never late, sometimes early"],
      "Good for \"this is taking too long\", not \"at 9:00 exactly\". And the emitted event is dated at the deadline, "
      "not when TTL got round to it.",
      "docs/Deadlines.md › What to expect"),
    Q("dead-local", "dead",
      "How do the tests exercise deadlines, given LocalStack's TTL sweep is unreliable?",
      ["They delete the deadline item themselves (`EventsTableSimulator.expire { }` or a `DeleteItem`)",
       "They mock `System.currentTimeMillis()`",
       "They wait up to 48 hours in CI",
       "They skip deadline tests locally"],
      "The service reacts to the REMOVE the same way, no matter who deleted the item.",
      "docs/Deadlines.md › Locally"),

    # ─── Wiring ───
    Q("wire-ctx", "wire",
      "`AwsKopipesContext(eventPublisher = myPublisher)`. Which fault manager do you get?",
      ["The default one, now publishing faults through `myPublisher`",
       "The default one, still publishing to EventBridge on `BUS_NAME`",
       "None: you must pass a fault manager too",
       "An in-memory one, because you overrode a default"],
      "Every argument's default is built from the arguments before it, so replacing one piece rewires what "
      "depends on it. `AwsKopipesContext()` alone is a complete production setup.",
      "docs/Wiring.md › The context"),
    Q("wire-lazy", "wire",
      "A function only uses DynamoDB. Does its context create an S3 client?",
      ["No: clients are created lazily, on the first call that needs them",
       "Yes, all five clients at construction",
       "Yes, but it's closed right away",
       "Only when `AWS_ENDPOINT_URL` is set"],
      "Lazy clients cost nothing for unused services, and their SDKs needn't even be on the classpath.",
      "docs/Wiring.md › The context"),
    Q("wire-build", "wire",
      "You forget `.entityStore(...)` on an `UpdatePipeline` builder. When do you find out?",
      ["At `build()`, when the Lambda starts: `entityStore is required`",
       "At the first event, as a fault",
       "Never: it defaults to `EntityStoreInMemory`",
       "At compile time"],
      "Wiring mistakes should surface at cold start, not halfway through a batch.",
      "docs/Wiring.md › Building components"),
    Q("wire-core-ctx", "wire",
      "What's the `core` (non-AWS) equivalent of `AwsKopipesContext`?",
      ["`KopipesContext` / `BasicKopipesContext`, whose default publisher keeps events in memory",
       "There isn't one; `core` components take no context",
       "`SpringKopipesContext`",
       "`TestContext`"],
      "Same idea, no AWS: handy for unit tests with in-memory fakes.",
      "docs/Wiring.md; core KopipesContext.kt"),

    # ─── Edges ───
    Q("edge-claim-why", "edge",
      "Why use a claim check?",
      ["EventBridge/SQS/SNS cap messages at 256 KB, and big events cost more everywhere they travel",
       "To encrypt events",
       "To guarantee ordering across shards",
       "To deduplicate events"],
      "Store the full event in S3, send a slim event with the envelope plus an `s3` reference. Consumers that only "
      "need the envelope never pay for the read.",
      "docs/ClaimCheck.md › Why"),
    Q("edge-claim-redeem", "edge",
      "Who redeems a claim check on the consuming side?",
      ["A `ClaimCheckRedeemer` passed to the adapter (`KinesisAdapter`, `SqsAdapter`, `FirehoseAdapter`)",
       "Each pipeline, in its `toUpdate`",
       "EventBridge, through an input transformer",
       "The `ClaimCheckStore`, on a schedule"],
      "Pipelines then see the original event. A failed S3 read becomes a fault, like any other step.",
      "docs/ClaimCheck.md › Redeeming"),
    Q("edge-eem", "edge",
      "In envelope encryption, what does `eem.dataKeys` hold?",
      ["Region → the data key, encrypted by that region's KMS master key (Base64)",
       "Field name → its ciphertext",
       "The plaintext AES key, for convenience",
       "Event id → KMS key ARN"],
      "A data key (DEK) encrypts the listed `fields` with AES-GCM; KMS encrypts the DEK. One encrypted DEK per "
      "region lets another region decrypt with a replicated key.",
      "docs/Encryption.md › Envelope Encryption Metadata"),
    Q("edge-replay-vs-resubmit", "edge",
      "You deployed a bug that produced **wrong** results without failing. Which tool fixes the aftermath?",
      ["`replay-events`: deploy the fix, replay the window from the event lake to that one function",
       "`resubmit-events`: it resends the faults",
       "Republish the events to the bus",
       "Delete the microstore and wait"],
      "No faults were raised, so there's nothing to resubmit. Replay to *one* service, never the whole bus: the "
      "others already have those events.",
      "docs/ReplayEvents.md"),
    Q("edge-replay-shape", "edge",
      "What does the target Lambda receive during a replay?",
      ["A Kinesis-shaped batch, `{\"Records\":[{\"kinesis\":{\"data\":...}}]}`, for its Kinesis handler",
       "An EventBridge event per lake object",
       "An S3 notification pointing at the lake",
       "A custom `ReplayRequest` JSON"],
      "Replay targets listeners: the functions that read the subsystem's channel. Tip: `DRY_RUN=true` first.",
      "docs/ReplayEvents.md › What the function receives"),
    Q("edge-lake", "edge",
      "Which statement about the event lake is FALSE?",
      ["Services query it while processing, to look up past events",
       "It's EventBridge → Firehose → S3, under date prefixes",
       "Each subsystem has its own lake",
       "It usually excludes `fault` events"],
      "The lake is **not a query store**. Services use their own streams and tables; the lake is for audit, "
      "analytics, recovery and replay.",
      "docs/EventLake.md"),

    # ─── Observability ───
    Q("obs-page", "obs",
      "The book's alerting rule is…",
      ["Page people on symptoms (work metrics), not causes (resource metrics)",
       "Page on every fault immediately",
       "Page only on iterator age",
       "Never page; dashboards are enough"],
      "A drop in `PAYMENT_COMPLETED` rate hurts customers; an iterator age spike may recover on its own.",
      "docs/Observability.md › Three kinds of data"),
    Q("obs-metrics", "obs",
      "Pipeline metrics are on, but nothing shows up in CloudWatch. What's the likely miss?",
      ["`METRICS` doesn't include `emf` (or `*`), so `EmfReporter` writes nothing",
       "You need a CloudWatch `PutMetricData` permission",
       "Metrics only work in Spring",
       "`NAMESPACE` must be set"],
      "EMF is just log lines CloudWatch turns into metrics, no API calls. Namespace defaults to `lambda-stream/metrics`.",
      "docs/Observability.md › Pipeline metrics"),
    Q("obs-iterator", "obs",
      "High iterator age **and** Lambda errors on a listener suggests…",
      ["An error is escaping instead of becoming a fault, so the shard is stuck",
       "The batch size is too small",
       "Too many faults are being published",
       "Normal replay traffic"],
      "Faults keep shards moving; an escaping exception makes Lambda retry the batch forever.",
      "docs/Observability.md › Monitors to start with"),
    Q("obs-canary", "obs",
      "In the regional health check, where does the synthetic canary run?",
      ["In the *other* region, calling this region's health API every minute",
       "In the same region, inside the trigger Lambda",
       "On a developer's laptop",
       "In Route 53"],
      "Its tracer item travels DynamoDB streams, S3, SNS, SQS, EventBridge and Kinesis and back. If the previous "
      "tracer didn't make it round, the region is marked unhealthy.",
      "docs/RegionalHealthCheck.md › Why a regional check"),

    # ─── Boss round: spot the bug ───
    Q("boss-ttl", "dead",
      "This deadline should fire an hour after the event. What's wrong?",
      ["`timestamp` is epoch **milliseconds** but `ttl` is epoch **seconds**: divide by 1000",
       "TTL must be in minutes",
       "`expire(true)` should be `expire(false)`",
       "Nothing; it's correct"],
      "As written, the deadline is ~1000× too far out: tens of thousands of years. "
      "Correct: `uow.event!!.timestamp!! / 1000 + 3600`.",
      "docs/Deadlines.md",
      code="""CorrelatePipeline.builder()
    .id("deposit-deadline")
    .correlationKeySuffix("deposit-deadline")
    .expire(true)
    .ttl { uow -> uow.event!!.timestamp!! + 3600 }
    // ...
    .build()""", boss=True),
    Q("boss-ctx", "wire",
      "This handler works, but something's off. What?",
      ["It builds a new context (and clients, pipelines) on every invocation instead of once per container",
       "`runBlocking` isn't allowed in Lambda",
       "`collect()` should be `toList()`",
       "`KinesisAdapter` needs the context's fault manager passed explicitly"],
      "One context per Lambda container, not per invocation: build it in a container class the handler creates "
      "once (`by lazy`).",
      "docs/Wiring.md › Pitfalls",
      code="""override fun handleRequest(event: KinesisEvent, ctx: Context): Void? = runBlocking {
    val context = AwsKopipesContext()
    val assembler = PipelineAssembler.builder().context(context)
        .addPipeline(collect(context)).build()
    assembler.assemble(KinesisAdapter(context, MyEventCodec).fromKinesis(event)).collect()
    null
}""", boss=True),
    Q("boss-env", "big",
      "A PR adds this to `DynamoDbSink`. Which project rule does it break?",
      ["Env vars are read only in `EnvironmentConfig`; components get config via constructor/context",
       "Sinks must not use `Int`",
       "`System.getenv` is not available on Lambda",
       "Defaults must be powers of two"],
      "Also makes it untestable without touching the process environment.",
      "AGENTS.md › Rules",
      code="""class DynamoDbSink(...) {
    private val parallel = System.getenv("PARALLEL")?.toInt() ?: 8
    ...
}""", boss=True),
    Q("boss-claim", "wire",
      "Why does `ClaimCheckStore` take its fault manager as a lambda here?",
      ["The fault manager publishes through the publisher that holds this store: a construction cycle",
       "So it can be swapped per event",
       "Lambdas are faster than objects on the JVM",
       "It's a Spring requirement"],
      "Passing `{ context.faultManager }` defers the lookup until the context exists.",
      "docs/Wiring.md › Pitfalls; docs/ClaimCheck.md",
      code="""eventPublisher = EventBridgePublisher(
    envConfig, eventBridge,
    claimCheckStore = ClaimCheckStore(envConfig, s3, faultManager = { context.faultManager }),
)""", boss=True),
    Q("boss-order", "idem",
      "This rule decides if a payment is complete. What's fragile about it?",
      ["It trusts the *last* item of `correlated`, which is key order, not time order: judge by presence instead",
       "`last()` throws on an empty list (and that's the only issue)",
       "`correlated` is always null in evaluate pipelines",
       "Nothing; correlated events are sorted by arrival"],
      "Prefer `events.any { it is FundsDeposited } && events.any { it is FundsWithdrawn }`, or sort by `timestamp`.",
      "docs/Idempotence.md › Collate before you decide",
      code=""".expression { uow ->
    uow.correlated!!.asPaymentEvents().last() is FundsDeposited
}""", boss=True),
    Q("boss-jar", "wire",
      "Faults from the shaded Lambda jar fail to deserialize their Kinesis `RawRecord`. Locally, tests pass. Why?",
      ["The fat jar didn't merge `META-INF/services/io.kopipes.core.RawRecordTypeProvider`",
       "Kinesis records can't be snapshotted",
       "kotlinx.serialization doesn't work in shaded jars",
       "The fault monitor uses a different codec"],
      "The AWS `RawRecord` variants register through a ServiceLoader file; shading must merge service files.",
      "docs/Wiring.md › Pitfalls",
      code="""tasks.shadowJar {
    archiveClassifier.set("all")
    // mergeServiceFiles()  ← commented out "to speed up the build"
}""", boss=True),
]

RANKS = [
    (0.00, "🐣 Poison Pill", "Everything's a fault right now. That's what resubmission is for!"),
    (0.40, "🪣 Batch Intern", "You know where the records go. Mostly."),
    (0.60, "🧵 Shard Wrangler", "Solid. A few edges to sand down."),
    (0.80, "🧯 Fault Whisperer", "You'd be trusted on call for this service."),
    (0.95, "🌊 Admiral of the Event Lake", "You could have written the framework. (Maybe you did.)"),
]

STREAK_LINES = {
    3: "🔥 3 in a row! Idempotent brilliance.",
    5: "⚡ 5 streak! Your iterator age is zero.",
    8: "🚀 8 streak! oneEventPerCorrelationKey energy.",
    12: "👑 12 streak! The whole shard bows.",
}

WRONG_QUIPS = [
    "Fault captured. Snapshot saved. Resubmit after reading 👇",
    "That one goes to the fault monitor.",
    "A poison record! Not to worry, the batch carries on.",
    "Retryable? Only if you read the explanation.",
]

RIGHT_QUIPS = ["Correct!", "Nailed it.", "Yes!", "Exactly.", "Committed to the microstore.", "Ack'd."]

# ───────────────────────────── progress ─────────────────────────────

STATE_FILE = os.path.expanduser("~/.kopipes-quiz.json")


def load_state():
    try:
        with open(STATE_FILE) as f:
            return json.load(f)
    except (OSError, ValueError):
        return {"best": 0, "games": 0, "missed": [], "streaks": {}}


def save_state(state):
    try:
        with open(STATE_FILE, "w") as f:
            json.dump(state, f, indent=2)
    except OSError:
        pass


def mastered(state, q):
    return state["streaks"].get(q.id, 0) >= 2


# ───────────────────────────── game ─────────────────────────────


@dataclass
class Game:
    questions: list
    state: dict
    score: int = 0
    correct: int = 0
    streak: int = 0
    best_streak: int = 0
    fifty_fifty: int = 1
    hints: int = 2
    log: list = field(default_factory=list)

    def multiplier(self):
        return 1 + min(self.streak // 3, 3)  # x1 → x4

    def play(self):
        total = len(self.questions)
        for n, q in enumerate(self.questions, 1):
            self.ask_one(n, total, q)
        self.finish()

    def ask_one(self, n, total, q):
        choices = q.choices[:]
        right = choices[0]
        random.shuffle(choices)
        letters = "abcd"[: len(choices)]
        hidden = set()

        print()
        bar = "━" * WIDTH
        tag = magenta(" 👾 BOSS: SPOT THE BUG ") if q.boss else cyan(f" {CHAPTERS[q.chapter]} ")
        print(dim(bar))
        print(f"{bold(f'Q{n}/{total}')} {tag}  {dim(f'score {self.score} · streak {self.streak} · x{self.multiplier()}')}")
        print()
        print(wrap(q.prompt))
        if q.code:
            print()
            for line in q.code.splitlines():
                print("    " + yellow(line))

        while True:
            print()
            for letter, ch in zip(letters, choices):
                if letter in hidden:
                    print(dim(f"  {letter}) ░░░░░░░░"))
                else:
                    print(wrap(f"{bold(letter + ')')} {ch}", "  "))
            extras = []
            if self.fifty_fifty and not hidden:
                extras.append("5 = 50/50")
            if self.hints:
                extras.append(f"h = hint ({self.hints})")
            extras.append("q = quit")
            ans = ask(f"\n{bold('Your answer')} {dim('[' + ', '.join(extras) + ']')}: ")

            if ans == "q":
                self.finish(early=True)
                sys.exit(0)
            if ans == "5" and self.fifty_fifty and not hidden:
                self.fifty_fifty -= 1
                wrong = [l for l, ch in zip(letters, choices) if ch != right]
                hidden.update(random.sample(wrong, len(wrong) - 1))
                print(dim("  Two wrong answers fade into the event lake…"))
                continue
            if ans == "h" and self.hints:
                self.hints -= 1
                print(yellow("  💡 " + (q.hint or f"Look in {q.see}.")))
                continue
            if ans in letters and ans not in hidden:
                break
            print(dim("  Pick one of: " + ", ".join(l for l in letters if l not in hidden)))

        picked = choices[letters.index(ans)]
        ok = picked == right
        streaks = self.state["streaks"]
        if ok:
            self.streak += 1
            self.best_streak = max(self.best_streak, self.streak)
            self.correct += 1
            gained = (20 if q.boss else 10) * self.multiplier()
            self.score += gained
            streaks[q.id] = streaks.get(q.id, 0) + 1
            if mastered(self.state, q) and q.id in self.state["missed"]:
                self.state["missed"].remove(q.id)
            print("\n" + green(f"✔ {random.choice(RIGHT_QUIPS)}  +{gained}"))
            if self.streak in STREAK_LINES:
                print(yellow(STREAK_LINES[self.streak]))
        else:
            if self.streak >= 3:
                print(dim(f"\n  (streak of {self.streak} lost)"))
            self.streak = 0
            streaks[q.id] = 0
            if q.id not in self.state["missed"]:
                self.state["missed"].append(q.id)
            print("\n" + red(f"✘ {random.choice(WRONG_QUIPS)}"))
            print(wrap(f"Answer: {right}", "  "))
        self.log.append((q, ok))

        print()
        print(wrap(q.explain, "  " + dim("│ ")))
        print(dim(f"  📖 {q.see}"))
        save_state(self.state)
        ask(dim("\n  ⏎ next "))

    def finish(self, early=False):
        answered = len(self.log)
        if not answered:
            return
        ratio = self.correct / answered
        rank = [r for r in RANKS if ratio >= r[0]][-1]
        st = self.state
        st["games"] += 1
        new_best = self.score > st.get("best", 0)
        st["best"] = max(st.get("best", 0), self.score)
        save_state(st)

        print("\n" + bold("═" * WIDTH))
        print(bold("  BATCH COMPLETE" if not early else "  BATCH INTERRUPTED (progress saved)"))
        print(bold("═" * WIDTH))
        print(f"  Correct      {self.correct}/{answered}  ({ratio:.0%})")
        print(f"  Score        {self.score}" + (yellow("  🏆 new personal best!") if new_best else dim(f"  (best {st['best']})")))
        print(f"  Best streak  {self.best_streak}")
        print(f"  Rank         {bold(rank[1])}")
        print(dim(f"               {rank[2]}"))

        by_ch = {}
        for q, ok in self.log:
            a, b = by_ch.get(q.chapter, (0, 0))
            by_ch[q.chapter] = (a + ok, b + 1)
        print("\n  " + bold("By chapter"))
        for ch, (a, b) in by_ch.items():
            filled = round(10 * a / b)
            meter = green("█" * filled) + dim("░" * (10 - filled))
            print(f"  {meter} {a}/{b}  {CHAPTERS[ch]}")

        misses = [q for q, ok in self.log if not ok]
        if misses:
            print("\n  " + bold("Your reading list") + dim(" (these come back next game)"))
            seen = set()
            for q in misses:
                if q.see not in seen:
                    seen.add(q.see)
                    print(f"  • {q.see}")
        total_mastered = sum(1 for q in QUESTIONS if mastered(st, q))
        print(dim(f"\n  Mastered {total_mastered}/{len(QUESTIONS)} questions overall "
                  f"(right twice in a row). Games played: {st['games']}."))
        print()


def pick(state, pool, n):
    """Missed questions first, then unmastered, then the rest, shuffled within each tier."""
    missed = [q for q in pool if q.id in state["missed"]]
    fresh = [q for q in pool if q not in missed and not mastered(state, q)]
    rest = [q for q in pool if q not in missed and q not in fresh]
    for tier in (missed, fresh, rest):
        random.shuffle(tier)
    return (missed + fresh + rest)[:n]


def banner():
    art = """
  ╭──────────────────────────────────────────────╮
  │   🌊  k o p i p e s   ·   t h e   q u i z  🌊  │
  ╰──────────────────────────────────────────────╯
"""
    print(cyan(art))
    print(dim("  records → adapter → units of work → pipelines → sinks → (faults → resubmit)"))


def menu(state):
    banner()
    print(dim(f"  Best score {state['best']} · games {state['games']} · "
              f"{len(state['missed'])} question(s) waiting for a rematch\n"))
    items = [("1", "Quick batch (10 random)", None, 10),
             ("2", "Full stream (every question)", None, len(QUESTIONS))]
    for i, (key, name) in enumerate(CHAPTERS.items(), 3):
        cnt = sum(1 for q in QUESTIONS if q.chapter == key)
        items.append((str(i), f"Chapter: {name} ({cnt})", key, cnt))
    items.append(("b", "👾 Boss round: spot the bug", "boss", 99))
    if state["missed"]:
        items.append(("r", f"🔁 Resubmit faults: retry your {len(state['missed'])} missed", "missed", 99))

    for key, label, *_ in items:
        print(f"  {bold(key)}  {label}")
    while True:
        choice = ask(f"\n{bold('Pick')}: ")
        for key, label, scope, n in items:
            if choice == key:
                if scope is None:
                    pool = QUESTIONS
                elif scope == "boss":
                    pool = [q for q in QUESTIONS if q.boss]
                elif scope == "missed":
                    pool = [q for q in QUESTIONS if q.id in state["missed"]]
                else:
                    pool = [q for q in QUESTIONS if q.chapter == scope]
                return pick(state, pool, n)
        print(dim("  Unknown option."))


def main():
    args = sys.argv[1:]
    if "--reset" in args:
        if os.path.exists(STATE_FILE):
            os.remove(STATE_FILE)
        print("Progress reset.")
        return
    state = load_state()
    state.setdefault("streaks", {})
    # drop ids of questions that no longer exist
    ids = {q.id for q in QUESTIONS}
    state["missed"] = [i for i in state.get("missed", []) if i in ids]

    if "--quick" in args:
        banner()
        questions = pick(state, QUESTIONS, 10)
    else:
        questions = menu(state)
    Game(questions, state).play()


if __name__ == "__main__":
    main()
