package io.kopipes.core

import kotlinx.serialization.Serializable

/** Represents a stream event. */
interface Event {
    val id: String?
    val timestamp: Long? // In milliseconds since epoch
    val partitionKey: String?
    val tags: Map<String, String>?
    val raw: RawRecord?

    val eem: EnvelopeEncryptionMetadata?

    // References to the events that triggered this event. Useful for diagnostics.
    val triggers: List<EventReference>?

    fun eventType(): String

    fun copyEvent(
        id: String? = this.id,
        timestamp: Long? = this.timestamp,
        partitionKey: String? = this.partitionKey,
        tags: Map<String, String>? = this.tags,
        raw: RawRecord? = this.raw,
        eem: EnvelopeEncryptionMetadata? = this.eem,
        triggers: List<EventReference>? = this.triggers
    ): Event
}

/** Reference to an event. */
@Serializable
data class EventReference(
    val id: String? = null,
    val type: String? = null,
    val timestamp: Long? = null,
)

/** Metadata for envelope encryption. */
@Serializable
data class EnvelopeEncryptionMetadata(
    val masterKeyAlias: String? = null,
    val dataKeys: Map<String, String>? = null, // region -> Base64 encrypted data key
    val fields: List<String>? = null,
    val algorithm: String? = "AES/GCM/NoPadding"
)

/** Exception thrown when a fault occurs. */
@Serializable
class FaultException : RuntimeException {

    @kotlinx.serialization.Transient
    var uow: UnitOfWork? = null

    constructor(uow: UnitOfWork?, cause: Throwable?) : super(cause) {
        this.uow = uow
    }

    constructor(uow: UnitOfWork?, message: String?, cause: Throwable?,enableSuppression: Boolean,
                writableStackTrace: Boolean) : super(message, cause, enableSuppression, writableStackTrace) {
        this.uow = uow
    }
}

const val FAULT_EVENT_TYPE : String = "fault"

/**
 * The type of an event that tells the operator a fault no longer needs them, such as a timeout whose answer came
 * late. It goes where faults go, and carries `faultId`, the id of the fault it clears.
 */
const val FAULT_CLEARED_EVENT_TYPE : String = "fault-cleared"