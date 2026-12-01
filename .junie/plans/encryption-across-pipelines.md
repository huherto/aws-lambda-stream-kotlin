# Requirements

### Overview & Goals
Make field-level envelope encryption available to every pipeline that publishes or reads sensitive events, not only
`CdcPipeline`. Following *Software Architecture Patterns for Serverless Systems* (Ch. 10, *Redacting sensitive data*):
a producer encrypts sensitive fields before an event leaves it, and only the consumers that need the data decrypt
it. The bus, channels, lake, microstores and fault events hold ciphertext.

Today encryption is a `CdcPipeline` builder option (`encryptionOptions`, `decrypt()`) plus hand-wired
`EventEncryption` steps in `aws`. The same split as `EntityStore` applies: the mechanism goes in `core` behind an
interface, and KMS becomes one implementation in `aws`.

### What the code does today (2026-11-17)
- `aws/utils/EncryptionUtils.kt`: AES-GCM over top-level JSON fields and DynamoDB maps/record images. The cipher is
  plain `javax.crypto`; only the data keys need KMS (`KmsConnector.generateDataKey`, `encrypt`, `decryptDataKey`).
- `aws/utils/EventEncryption.kt`: flow steps `encryptEvent`, `decryptEvent`, `decryptChangeEvent`. Encrypting turns a
  typed event into a `JsonEvent` with `eem`; decrypting returns a `JsonEvent` too, never the typed event.
- `CdcPipeline`: `encryptionOptions(...)`/`encryptEvent(...)` before publishing; `decrypt()` on the incoming stream.
- One `EncryptionOptions` for every event a pipeline publishes; a new data key (a KMS call) per event.
- Only top-level fields can be encrypted (`json[field]`).
- `UnitOfWork.undecryptedEvent` is set on decryption, but nothing reads it: a fault's `UnitOfWorkSnapshot.event` holds
  the decrypted (plaintext) event.
- No example encrypts anything; encryption is covered by unit tests only.

### Gaps this plan closes
| Where | Gap |
|---|---|
| `TranslatePipeline` (ingress gateway) | Publishes an outside system's data, often the most sensitive, with no encryption option |
| `EvaluatePipeline`, `ActionPipeline` refusals | Publish events built from others' content, unencrypted |
| `MaterializePipeline`, `UpdatePipeline`, `ActionPipeline` | No way to read an encrypted field in `toUpdate`/the action |
| Adapters | A typed codec can't decode an event whose encrypted field (an object, a number) is now a base64 string |
| Faults | The fault snapshot carries the plaintext event |
| Field paths | Nested fields (`payment.from.account`) can't be encrypted |

### Scope
- **In scope:** the core encryption abstraction, a KMS implementation, an encrypting `EventPublisher`, decryption for
  consumer flavors, decoding encrypted events, faults without plaintext, nested field paths, docs, the payments example.
- **Out of scope:** data key caching (reusing one data key for many events, as the AWS Encryption SDK does);
  crypto-shredding with per-subject keys (docs/Encryption.md already describes how to build it); decrypting the
  correlated events an `EvaluatePipeline` rule reads from the microstore.

### Functional Requirements
1. `core` holds the cipher, the encryption policy and the pipeline integration, with no AWS dependency.
2. Keys come from a `DataKeyProvider` interface: `KmsDataKeyProvider` in `aws`, `InMemoryDataKeyProvider` in `core`.
3. An `EncryptionPolicy` says which fields of which event types are encrypted, under which master key.
4. Any pipeline that publishes through an `EncryptingEventPublisher` encrypts per the policy, without its own option.
5. A consumer flavor opts into decryption. Collect and Correlate never decrypt, so microstores keep ciphertext.
6. A decrypted event is the typed event (decoded by the service's `EventCodec`), not a `JsonEvent`.
7. An event with `eem` that the service's codec can't decode still flows, as a `JsonEvent`.
8. Fault events never contain a plaintext version of an encrypted field.
9. Field paths may be dotted (`payment.from.account`).
10. The wire format (`eem`, base64 AES-GCM fields, per-region `dataKeys`) stays as it is: events encrypted today still
    decrypt.

### Non-Functional Requirements
- Preserve replay and fault-resubmission semantics: a resubmitted fault or a replay from the lake redelivers
  ciphertext and is decrypted again on the way in.
- No global state: the policy and provider come through constructors/builders (AGENTS.md).
- Keep `CdcPipeline`'s builder methods (`encryptionOptions`, `encryptEvent`, `decrypt`) working.

# Technical Design

### Core (`io.kopipes.core.encryption`)
```kotlin
/** A data key: plaintext for this process, wrapped (per region) for the event's `eem`. */
class DataKey(val plaintext: ByteArray, val wrapped: Map<String, String>)

interface DataKeyProvider {
    suspend fun generate(masterKey: String): DataKey
    suspend fun unwrap(masterKey: String, wrapped: Map<String, String>): ByteArray
}

/** Which fields of an event are encrypted, under which master key; null leaves the event alone. */
fun interface EncryptionPolicy {
    fun metadataFor(event: Event): EnvelopeEncryptionMetadata?
    // EncryptionPolicy.byType("PAYMENT_SUBMITTED" to fields(...), ...), EncryptionPolicy.all(eem)
}

class EventEncryptor(provider: DataKeyProvider, policy: EncryptionPolicy) {
    suspend fun encrypt(event: Event): Event                       // JsonEvent with eem, or the event unchanged
    suspend fun decrypt(event: Event, codec: EventCodec): Event     // the typed event, decoded from plaintext JSON
}
```
- `FieldCipher`: AES-GCM over `JsonObject` fields with dotted paths, moved from `EncryptionUtils.encryptJsonObject` /
  `decryptJsonObject` (same algorithm, IV and tag lengths, base64 layout).
- `InMemoryDataKeyProvider`: master keys held in memory, AES key wrap; for tests and local runs.
- `EncryptingEventPublisher(delegate, encryptor, fm)`: an `EventPublisher` that encrypts each unit's event, then
  publishes through `delegate`. A unit whose encryption fails is a fault, and nothing is published for it.
- `Flow<UnitOfWork>.decryptEvents(encryptor, codec, fm)`: decrypts events that carry `eem`, keeps the encrypted one in
  `undecryptedEvent`; a failure is a fault.

### AWS
- `KmsDataKeyProvider(kms: KmsConnectors, regions: List<String>)`: `GenerateDataKey` in the context's region,
  `Encrypt` for the other regions, `Decrypt` with the key of the current region (today's `encryptJsonObject` logic).
- `EncryptionUtils` keeps the DynamoDB map and record image functions and uses `FieldCipher` for the bytes.
- `EventEncryption.encryptEvent`/`decryptEvent` become thin wrappers over `EventEncryptor`; `decryptChangeEvent`
  stays (it decrypts table items, an `aws` concern).
- `CdcPipeline.encryptionOptions(...)` builds an `EncryptingEventPublisher` around its publisher with
  `EncryptionPolicy.all(options.eem)`.

### Decoding encrypted events (adapters)
An encrypted field is a base64 string where the typed class expects an object or a number, so the typed decode fails.
Adapters (`KinesisAdapter`, `SqsAdapter`, `EventBridgeAdapter`) decode an event whose JSON has `eem` with the typed
codec when it succeeds, and otherwise as a `JsonEvent`. `decryptEvents` then decodes the plaintext JSON with the
service's codec, so `toUpdate` sees the typed event.

### Consumer flavors
- `MaterializePipeline`, `UpdatePipeline`, `ActionPipeline`: builder option `.decrypt(encryptor, codec)`; the step runs
  after the event filter, before the user's function.
- `CollectPipeline`, `CorrelatePipeline`: no option. They store what they heard.
- `TranslatePipeline`, `EvaluatePipeline`: encrypt through the publisher; no builder option of their own.

### Faults
When a unit has `undecryptedEvent`, the fault snapshot uses it in place of `event`. When a producer's unit faults
before its event is encrypted, the snapshot's event is replaced with its encrypted form if encryption succeeds, else
with the event's id, type and timestamp only. Resubmission works from the record, which is still ciphertext.

### Wiring
```kotlin
val encryptor = EventEncryptor(KmsDataKeyProvider(context.kmsConnectors, regions), PaymentsPolicy)
val publisher = EncryptingEventPublisher(context.eventPublisher, encryptor, context.faultManager)

TranslatePipeline.builder().eventPublisher(publisher)      // encrypts like every pipeline given this publisher
MaterializePipeline.builder().decrypt(encryptor, PaymentsEventCodec)
```

```mermaid
graph LR
    subgraph Producer
        P[any publishing pipeline] --> EP[EncryptingEventPublisher] --> PUB[EventBridgePublisher]
    end
    PUB --> BUS[(bus, channels, lake: ciphertext)]
    BUS --> AD[adapter: typed or JsonEvent]
    AD --> C[Collect / Correlate: store ciphertext]
    AD --> D[decryptEvents] --> M[Materialize / Update / Action]
    EP -. keys .-> KP[DataKeyProvider: KMS or in memory]
    D -. keys .-> KP
```

### File Structure
- `core/src/main/kotlin/io/kopipes/core/encryption/`: `DataKeyProvider.kt`, `InMemoryDataKeyProvider.kt`,
  `FieldCipher.kt`, `EncryptionPolicy.kt`, `EventEncryptor.kt`, `EncryptingEventPublisher.kt`, `DecryptEvents.kt` (new)
- `aws/src/main/kotlin/io/kopipes/aws/utils/KmsDataKeyProvider.kt` (new)
- `aws/src/main/kotlin/io/kopipes/aws/utils/EncryptionUtils.kt`, `EventEncryption.kt` (delegate to core)
- `aws/src/main/kotlin/io/kopipes/aws/flavors/CdcPipeline.kt` (encryption through the publisher)
- `aws/src/main/kotlin/io/kopipes/aws/from/KinesisAdapter.kt`, `SqsAdapter.kt`, `EventBridgeAdapter.kt` (decode fallback)
- `core/src/main/kotlin/io/kopipes/core/flavors/MaterializePipeline.kt`, `UpdatePipeline.kt`, `ActionPipeline.kt`
  (`decrypt` option)
- fault snapshotting in `core/src/main/kotlin/io/kopipes/core/serialization/` (no plaintext)
- `docs/Encryption.md`, `docs/Wiring.md`, `docs/Pipelines.md`

# Testing

### Key Scenarios
1. **Compatibility:** an event encrypted by today's `EventEncryption.encryptEvent` decrypts with `EventEncryptor` and
   `KmsDataKeyProvider`, and the reverse.
2. **Cipher:** round trip of strings, numbers, objects and dotted paths; a tampered ciphertext fails (GCM tag); a
   missing field is skipped.
3. **Policy:** only the listed types and fields are encrypted; other events pass unchanged and carry no `eem`.
4. **Publisher:** `EncryptingEventPublisher` over `EventPublisherInMemory` publishes ciphertext; an encryption failure
   is a fault and publishes nothing.
5. **Decoding:** an adapter given an encrypted event that the typed codec rejects yields a `JsonEvent` with `eem`.
6. **Consumers:** `MaterializePipeline` with `decrypt` sees the typed, plaintext event; without it, the store gets
   ciphertext; `CollectPipeline` stores ciphertext.
7. **Faults:** a fault after decryption, and one before encryption, contain no plaintext field.
8. **Multi-region:** the in-memory provider wraps for two regions; either region decrypts.

### Edge Cases
- An event with `eem` but no data key for the current region: a fault naming the region.
- A policy naming a field the event doesn't have.
- `decrypt` on an event without `eem` passes it unchanged.
- Replay from the lake and fault resubmission decrypt again on the way in.

### Integration
LocalStack KMS: payments itests check that the bus, the lake and fault events hold ciphertext for the encrypted fields,
and that the BFF's view and the gateways see plaintext.

# Delivery Steps

### Step 1: Core cipher and key providers
- Add `DataKey`, `DataKeyProvider`, `InMemoryDataKeyProvider` and `FieldCipher` (with dotted paths) in `core`.
- Unit tests: round trips, tampering, dotted paths, two regions.

### Step 2: KMS provider and compatibility
- Add `KmsDataKeyProvider`; make `EncryptionUtils` and `EventEncryption` use `FieldCipher` and the provider.
- Existing encryption tests pass unchanged; add the old/new compatibility tests.

### Step 3: Policy, encryptor and encrypting publisher
- Add `EncryptionPolicy`, `EventEncryptor`, `EncryptingEventPublisher`, `decryptEvents`.
- Rebuild `CdcPipeline`'s encryption on the publisher, keeping its builder methods.

### Step 4: Decoding and consumer flavors
- Adapters fall back to `JsonEvent` for encrypted events the codec rejects.
- `decrypt(encryptor, codec)` on `MaterializePipeline`, `UpdatePipeline` and `ActionPipeline`.

### Step 5: Faults without plaintext
- Fault snapshots use `undecryptedEvent`, or the encrypted or reduced event for producers.

### Step 6: Docs
- Rewrite the *Pipeline Integration* part of `docs/Encryption.md` around the policy, the publisher and `decrypt`; add
  the wiring to `docs/Wiring.md`; mention `decrypt` in `docs/Pipelines.md`.

### Step 7: Payments example
- Encrypt `payment.from.account` and `payment.to.account` with a KMS key in LocalStack; the BFF's listener and the
  gateways decrypt; the control service and the lake keep ciphertext.
- Run the payments itests on a clean LocalStack.

# Open Questions
1. **Decrypting at the adapter instead of per pipeline.** Simpler for functions whose pipelines all need plaintext,
   but a function that also runs Collect would store plaintext. The plan decrypts per pipeline.
2. **Typed codecs and encrypted fields.** The alternative to the `JsonEvent` fallback is requiring encrypted fields to
   be `String` in event classes. That is simpler, but leaks the encryption into the domain model.
3. **Deprecating `CdcPipeline.encryptionOptions`** once every publisher can encrypt, or keeping it as a shortcut.
