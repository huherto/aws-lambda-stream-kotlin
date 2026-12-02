package io.kopipes.core.sinks

import io.kopipes.core.UnitOfWork
import kotlinx.coroutines.flow.Flow

interface EventsMicrostore {

    data class SaveOptions(
        val pk: String,
        val sk: String,
        val discriminator : String,
        val timeStamp : Long?,
        val awsRegion : String? = null, // null: the microstore writes its own region
        val sequenceNumber : String? = null,
        val ttl: Long? = null, // Epoch in seconds.
        val expire: Boolean,
        val data : String? = null,
        val includeRaw: Boolean = true,
        val suffix : String,
        val pipelineId : String? = null,
    )

    data class QueryParams @JvmOverloads constructor(
        val pk: String? = null,
        val correlation: Boolean,
        val data: String? = null,
        val index: String? = null,
        val consistentRead: Boolean = true,
    )

    fun save(flow: Flow<UnitOfWork>) : Flow<UnitOfWork>

    fun queryByPk(flow: Flow<UnitOfWork>): Flow<UnitOfWork>

    /**
     * Claims an item for the event in each unit of work, **first writer wins**. It saves the item, as [save] does from
     * the [SaveOptions], only if no item has its `pk` and `sk` yet, or the one there holds the same `data` (the
     * claimant's id). It emits only the units of work that hold the claim: a repeat of the winner passes, any other
     * claimant is dropped. See [io.kopipes.core.flavors.EvaluatePipeline.Builder.claim].
     */
    fun claim(flow: Flow<UnitOfWork>): Flow<UnitOfWork> =
        throw UnsupportedOperationException("${this::class.simpleName} doesn't support claims")

}