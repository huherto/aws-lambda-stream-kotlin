package io.kopipes.aws.sinks

import aws.sdk.kotlin.services.dynamodb.DynamoDbClient
import aws.sdk.kotlin.services.dynamodb.model.*
import io.kopipes.aws.AwsKopipesContext
import io.kopipes.aws.connectors.DynamoDbClientFactory
import io.kopipes.aws.extensions.*
import io.kopipes.aws.utils.nullableBool
import io.kopipes.aws.utils.nullableN
import io.kopipes.aws.utils.nullableS
import io.kopipes.core.Event
import io.kopipes.core.FaultException
import io.kopipes.core.JsonEvent
import io.kopipes.core.UnitOfWork
import io.kopipes.core.faults.FaultManager
import io.kopipes.core.metrics.withStepMetrics
import io.kopipes.core.sinks.EventsMicrostore
import io.kopipes.core.sinks.queryParams
import io.kopipes.core.sinks.saveOptions
import io.kopipes.core.utils.mapParallel
import io.kopipes.core.utils.omit
import kotlinx.coroutines.flow.Flow
import mu.KotlinLogging

/** DynamoDB-backed implementation of [EventsMicrostore]. */
open class DynamoDbEventsMicrostore @JvmOverloads constructor(
    private val dynamoDbClientFactory: DynamoDbClientFactory,
    private val faultManager: FaultManager,
    private val tableName: String = "events",
    private val parallel: Int = 4,
    /** Written as `awsregion` when the save options don't name a region. */
    private val awsRegion: String? = null,
    private val stepMetrics: Boolean = false,
) : EventsMicrostore {

    /** Uses the events table (`EVENT_TABLE_NAME`, else `ENTITY_TABLE_NAME`) and settings from [context]. */
    constructor(context: AwsKopipesContext) : this(
        dynamoDbClientFactory = context.dynamoDbClientFactory,
        faultManager = context.faultManager,
        tableName = context.envConfig.tableName() ?: "events",
        parallel = context.envConfig.parallel() ?: 4,
        awsRegion = context.envConfig.awsRegion(),
        stepMetrics = context.stepMetrics,
    )

    private val logger = KotlinLogging.logger { }

    init {
        logger.info { "DynamoDbEventsMicrostore initialized with tableName: $tableName" }
    }

    private fun omitRaw(event: Event?): String {
        if (event == null) return ""
        return omit(event, "raw")
    }

    internal fun toQueryRequest(uow: UnitOfWork): UnitOfWork {
        val queryParams = uow.queryParams ?: return uow
        val pk = queryParams.pk
        val isCorrelation = queryParams.correlation
        val data = queryParams.data

        val targetTable = this.tableName
        if (isCorrelation) {
            if (pk.isNullOrEmpty()) return uow
            val request = QueryRequest {
                tableName = targetTable
                keyConditionExpression = "#pk = :pk"
                expressionAttributeNames = mapOf("#pk" to "pk")
                expressionAttributeValues = mapOf(":pk" to AttributeValue.S(pk))
                consistentRead = queryParams.consistentRead
            }
            return uow.withQueryRequest(request)
        } else {
            if (data.isNullOrEmpty()) return uow
            val request = QueryRequest {
                tableName = targetTable
                indexName = queryParams.index ?: "DataIndex"
                keyConditionExpression = "#data = :data"
                expressionAttributeNames = mapOf("#data" to "data")
                expressionAttributeValues = mapOf(":data" to AttributeValue.S(data))
            }
            return uow.withQueryRequest(request)
        }
    }

    internal fun unmarshall(eventAsString: String, uow: UnitOfWork? = null): Event? {
        val jsonEvent: JsonEvent? = try {
            JsonEvent(eventAsString)
        } catch (e: Exception) {
            logger.error(e) { "Failed to parse event: $eventAsString" }
            faultManager.redirectFailure(FaultException(uow, e))
            null
        }
        return jsonEvent
    }

    internal fun toCorrelated(uow: UnitOfWork): UnitOfWork {
        if (uow.queryResponse == null) return uow

        val correlatedEvents = uow.queryResponse?.items?.mapNotNull { item ->
            val eventString = (item["event"] as? AttributeValue.S)?.value
            eventString?.let { unmarshall(it, uow) }
        }
        return uow.copy(
            correlated = correlatedEvents
        )
    }

    internal fun putRequest(uow: UnitOfWork): UnitOfWork {
        val event: Event? = uow.event

        val saveOptions = uow.saveOptions ?: return uow.withPutRequest(null)
        val itemValues = with(saveOptions) {
            val encodedEvent = if (includeRaw) event?.toString() else omitRaw(event)
            mapOf(
                "pk" to nullableS(pk),
                "sk" to nullableS(sk),
                "discriminator" to nullableS(discriminator),
                "timestamp" to nullableN(timeStamp?.toString()),
                "awsregion" to nullableS(awsRegion ?: this@DynamoDbEventsMicrostore.awsRegion),
                "sequenceNumber" to nullableS(sequenceNumber),
                "ttl" to nullableN(ttl?.toString()),
                "expire" to nullableBool(expire),
                "suffix" to nullableS(suffix),
                "data" to nullableS(data),
                "pipelineId" to nullableS(pipelineId),
                "event" to nullableS(encodedEvent),
            )
        }

        val targetTable = this.tableName
        val putRequest = PutItemRequest {
            tableName = targetTable
            item = itemValues
        }
        return uow.withPutRequest(putRequest)
    }

    override fun save(flow: Flow<UnitOfWork>): Flow<UnitOfWork> =
        flow.mapParallel(parallel) { uow ->
            faultManager.faulty(uow) { item ->
                val prepared = putRequest(item)
                prepared.withStepMetrics("save", stepMetrics) { uowWithMetrics ->
                    putDynamoDb(uowWithMetrics)
                }
            }
        }

    /** The put for a claim: only if the item is absent, or already claimed by the same `data`. */
    internal fun claimRequest(uow: UnitOfWork): UnitOfWork {
        val claimant = uow.saveOptions?.data ?: error("A claim needs the claimant's id as its data")
        val put = putRequest(uow).putRequest ?: return uow
        return uow.withPutRequest(put.copy {
            conditionExpression = "attribute_not_exists(#pk) OR #data = :data"
            expressionAttributeNames = mapOf("#pk" to "pk", "#data" to "data")
            expressionAttributeValues = mapOf(":data" to AttributeValue.S(claimant))
        })
    }

    override fun claim(flow: Flow<UnitOfWork>): Flow<UnitOfWork> =
        flow.mapParallel(parallel) { uow ->
            faultManager.faulty(uow) { item ->
                try {
                    claimRequest(item).withStepMetrics("claim", stepMetrics) { putDynamoDb(it) }
                } catch (e: ConditionalCheckFailedException) {
                    logger.info { "Claim ${item.saveOptions?.pk}/${item.saveOptions?.sk} is held by another: dropped" }
                    null
                }
            }
        }

    override fun queryByPk(flow: Flow<UnitOfWork>): Flow<UnitOfWork> =
        flow.mapParallel(parallel) { uow ->
            faultManager.faulty(uow) { item ->
                val prepared = toQueryRequest(item)
                val queried = prepared.withStepMetrics("query", stepMetrics) { uowWithMetrics ->
                    queryDynamoDb(uowWithMetrics)
                }
                toCorrelated(queried)
            }
        }

    private fun getClient(uow: UnitOfWork): DynamoDbClient {
        val pipelineId = uow.pipeline?.id ?: "unknown"
        return dynamoDbClientFactory.getClient(pipelineId)
    }

    private suspend fun putDynamoDb(uow: UnitOfWork): UnitOfWork {
        val client = getClient(uow)
        val putResponse = uow.putRequest?.let {
            client.putItem(it)
        }
        return uow.withPutResponse(putResponse)
    }

    private suspend fun queryDynamoDb(uow: UnitOfWork): UnitOfWork {
        val queryRequest = uow.queryRequest ?: return uow.withQueryResponse(null)
        val client = getClient(uow)

        var cursor: Map<String, AttributeValue>? = queryRequest.exclusiveStartKey
        var itemsCount = 0
        val allItems = mutableListOf<Map<String, AttributeValue>>()
        lateinit var lastResponse: QueryResponse

        do {
            val currentRequest = queryRequest.copy {
                exclusiveStartKey = cursor
            }
            val response = client.query(currentRequest)
            val items = response.items ?: emptyList()
            itemsCount += items.size
            allItems += items
            lastResponse = response

            cursor = if (
                response.lastEvaluatedKey?.isNotEmpty() == true &&
                (currentRequest.limit == null || itemsCount < currentRequest.limit!!)
            ) {
                response.lastEvaluatedKey
            } else {
                null
            }
        } while (cursor != null)

        val aggregatedResponse = lastResponse.copy {
            items = allItems
            lastEvaluatedKey = null
            count = allItems.size
        }

        return uow.withQueryResponse(aggregatedResponse)
    }
}
