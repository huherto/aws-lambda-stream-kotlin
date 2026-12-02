package io.kopipes.core.flavors

import io.kopipes.core.UnitOfWork
import io.kopipes.core.faults.FaultManager
import io.kopipes.core.flavors.EvaluatePipelineTest.*
import io.kopipes.core.sinks.EventPublisherInMemory
import io.kopipes.core.sinks.EventsMicrostoreInMemory
import io.kotest.matchers.collections.shouldBeEmpty
import io.kotest.matchers.collections.shouldContainExactly
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test

/** Claims: pipelines that share a claim name emit at most one event per correlation key between them. */
class EvaluatePipelineClaimTest {

    private val publisher = EventPublisherInMemory()
    private val fm = FaultManager(publisher)
    private val store = EventsMicrostoreInMemory()

    private fun rule(id: String, type: String, claim: String? = "outcome"): EvaluatePipeline =
        EvaluatePipeline.builder()
            .id(id)
            .eventPublisher(publisher)
            .eventsMicrostore(store)
            .eventCodec(SimpleEventCodec())
            .emit { listOf(TestEvent(type = type)) }
            .oneEventPerCorrelationKey()
            .apply { if (claim != null) claim(claim) }
            .build()

    private fun correlation(id: String = "stream-record-1", pk: String = "p-7", discriminator: String = "CORREL") =
        UnitOfWork(event = DummyTableChangeEvent(id = id, pk = pk, suffix = null, discriminator = discriminator))

    private fun publishedIds() = publisher.getUows().map { it.event!!.id }

    @Test
    fun `the first rule to claim publishes, and a later rule with the same claim doesn't`(): Unit = runBlocking {
        // Arrange
        val done = rule("done", "COMPLETED")
        val undone = rule("undone", "FAILED")
        undone.connect(fm, flowOf(correlation())).toList()

        // Act
        done.connect(fm, flowOf(correlation(id = "stream-record-2"))).toList()

        // Assert
        publishedIds() shouldContainExactly listOf("p-7.undone")
    }

    @Test
    fun `the holder firing again publishes again, with the same id`(): Unit = runBlocking {
        // Arrange
        val done = rule("done", "COMPLETED")
        done.connect(fm, flowOf(correlation())).toList()

        // Act
        done.connect(fm, flowOf(correlation(id = "stream-record-2"))).toList()

        // Assert
        publishedIds() shouldContainExactly listOf("p-7.done", "p-7.done")
    }

    @Test
    fun `a claim is per correlation key`(): Unit = runBlocking {
        // Arrange
        val done = rule("done", "COMPLETED")
        val undone = rule("undone", "FAILED")

        // Act
        undone.connect(fm, flowOf(correlation(pk = "p-7"))).toList()
        done.connect(fm, flowOf(correlation(pk = "p-8"))).toList()

        // Assert
        publishedIds() shouldContainExactly listOf("p-7.undone", "p-8.done")
    }

    @Test
    fun `the claim item keeps the event, under the correlation key, for later queries`(): Unit = runBlocking {
        // Arrange
        val done = rule("done", "COMPLETED")

        // Act
        done.connect(fm, flowOf(correlation())).toList()

        // Assert
        val claimed = store.getStored().getValue("p-7").single()
        claimed.event!!.id shouldBe "p-7.done"
        claimed.event!!.eventType() shouldBe "COMPLETED"
    }

    @Test
    fun `a claim item on the table's stream triggers no rule`(): Unit = runBlocking {
        // Arrange
        val done = rule("done", "COMPLETED", claim = null)

        // Act
        val results = done.connect(fm, flowOf(correlation(discriminator = EvaluatePipeline.CLAIM))).toList()

        // Assert
        results.shouldBeEmpty()
        publisher.getUows().shouldBeEmpty()
    }

    @Test
    fun `without a claim every rule publishes`(): Unit = runBlocking {
        // Arrange
        val done = rule("done", "COMPLETED", claim = null)
        val undone = rule("undone", "FAILED", claim = null)

        // Act
        undone.connect(fm, flowOf(correlation())).toList()
        done.connect(fm, flowOf(correlation(id = "stream-record-2"))).toList()

        // Assert
        publishedIds() shouldContainExactly listOf("p-7.undone", "p-7.done")
    }
}
