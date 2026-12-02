package org.myorg.payments

import io.kopipes.core.faults.FaultEvent
import io.kopipes.core.serialization.snapshots.ErrorSnapshot
import org.myorg.payments.PaymentEvent.Companion.DEPOSIT_FAILED
import org.myorg.payments.PaymentEvent.Companion.FUNDS_DEPOSITED
import org.myorg.payments.PaymentEvent.Companion.FUNDS_REFUNDED
import org.myorg.payments.PaymentEvent.Companion.FUNDS_WITHDRAWN
import org.myorg.payments.PaymentEvent.Companion.PAYMENT_COMPLETED
import org.myorg.payments.PaymentEvent.Companion.PAYMENT_FAILED
import org.myorg.payments.PaymentEvent.Companion.REFUND_FAILED
import org.myorg.payments.PaymentEvent.Companion.WITHDRAWAL_FAILED

/*
 * The payment process, as plain functions of what has been heard for a payment. No framework here: the pipelines in
 * TriggerContainer decide *when* a rule runs, these decide *what* it emits. Each rule depends only on which events
 * have been heard, and on whether the payment's outcome is already out, never on arrival order otherwise.
 *
 * Two rules settle conflicts (L1 D9): **success wins while no outcome is out**, and **an outcome is never
 * withdrawn**. The outcome rules (*) share one claim: the first to emit holds it for good, and the others publish
 * nothing for the payment. The claim keeps the outcome among what's heard, so the other rules see it's out.
 *
 * | Rule            | When it has heard…                                                    | It emits                      |
 * |-----------------|-----------------------------------------------------------------------|-------------------------------|
 * | start           | PAYMENT_SUBMITTED                                                     | WITHDRAWAL_REQUESTED          |
 * | next-step       | FUNDS_WITHDRAWN, and no outcome out                                   | DEPOSIT_REQUESTED             |
 * | nothing-to-undo*| WITHDRAWAL_FAILED, not FUNDS_WITHDRAWN, not FUNDS_DEPOSITED           | PAYMENT_FAILED (its reason)   |
 * | done*           | FUNDS_DEPOSITED, even after DEPOSIT_FAILED                            | PAYMENT_COMPLETED             |
 * | compensate      | DEPOSIT_FAILED, not FUNDS_DEPOSITED, and no outcome out               | REFUND_REQUESTED              |
 * | undone*         | FUNDS_REFUNDED, not FUNDS_DEPOSITED                                   | PAYMENT_FAILED (deposit's)    |
 * | refund-failed   | REFUND_FAILED, not FUNDS_REFUNDED, not FUNDS_DEPOSITED, no outcome out | a fault; no outcome yet      |
 * | conflict        | a step's exit and its abort (withdrawal or deposit)                   | a fault; the other rules go on|
 * | expired-<step>  | the step's entry, by its deadline no answer, and no outcome out       | PAYMENT_EXPIRED               |
 * | timeout-<step>  | the same                                                              | the step's timeout fault      |
 * | cleared-<step>  | the step's exit or abort, and its PAYMENT_EXPIRED                     | fault-cleared (L1 D11)        |
 *
 * The outcome rules don't check "no outcome out" themselves: a rule that holds the claim must be able to publish
 * again (after a failed publish, say), and the claim already stops the others.
 */

/** Everything heard for one payment: the events correlated under its id, and the outcome's claim, if any. */
class Heard(val events: List<PaymentEvent>) {
    val types: Set<String> = events.map { it.eventType() }.toSet()

    operator fun contains(type: String): Boolean = type in types

    inline fun <reified T : PaymentEvent> first(): T? = events.filterIsInstance<T>().firstOrNull()

    /** `PAYMENT_EXPIRED` for [step] was heard: the control service published it, and heard it back. */
    fun expired(step: String): Boolean = events.filterIsInstance<PaymentExpired>().any { it.step == step }
}

/** A step's exit and abort, the two answers that settle it. */
data class StepAnswers(val step: String, val exit: String, val abort: String)

val STEP_ANSWERS = listOf(
    StepAnswers(Steps.WITHDRAWAL, exit = FUNDS_WITHDRAWN, abort = WITHDRAWAL_FAILED),
    StepAnswers(Steps.DEPOSIT, exit = FUNDS_DEPOSITED, abort = DEPOSIT_FAILED),
    StepAnswers(Steps.REFUND, exit = FUNDS_REFUNDED, abort = REFUND_FAILED),
)

fun answersOf(step: String): StepAnswers = STEP_ANSWERS.first { it.step == step }

/** The payment's outcome is out: its claim, `PAYMENT_COMPLETED` or `PAYMENT_FAILED`, is among what's heard. */
fun outcomeOut(heard: Heard): Boolean = PAYMENT_COMPLETED in heard || PAYMENT_FAILED in heard

// ---- When each rule holds ----

fun nextStepHolds(heard: Heard): Boolean = FUNDS_WITHDRAWN in heard && !outcomeOut(heard)

/** Success wins: a posted withdrawal, or a credited card, means there's no "nothing to undo". */
fun nothingToUndoHolds(heard: Heard): Boolean =
    WITHDRAWAL_FAILED in heard && FUNDS_WITHDRAWN !in heard && FUNDS_DEPOSITED !in heard

/** Success wins: a credited card completes the payment, even after a decline. */
fun doneHolds(heard: Heard): Boolean = FUNDS_DEPOSITED in heard

fun compensateHolds(heard: Heard): Boolean =
    DEPOSIT_FAILED in heard && FUNDS_DEPOSITED !in heard && !outcomeOut(heard)

fun undoneHolds(heard: Heard): Boolean = FUNDS_REFUNDED in heard && FUNDS_DEPOSITED !in heard

/** Refund failed: the money is still owed, until the operator's fix in core checking arrives as FUNDS_REFUNDED. */
fun refundStillOwed(heard: Heard): Boolean =
    REFUND_FAILED in heard && FUNDS_REFUNDED !in heard && FUNDS_DEPOSITED !in heard && !outcomeOut(heard)

/**
 * Conflict: the withdrawal or the deposit was both done and failed. A refund that failed and then posted is not a
 * conflict: it's the operator's fix landing.
 */
fun conflict(heard: Heard): Boolean = conflictingStep(heard) != null

fun conflictingStep(heard: Heard): String? =
    STEP_ANSWERS.filter { it.step != Steps.REFUND }.firstOrNull { it.exit in heard && it.abort in heard }?.step

/** The step has neither its exit nor its abort. */
fun unanswered(step: String, heard: Heard): Boolean {
    val answers = answersOf(step)
    return answers.exit !in heard && answers.abort !in heard
}

/** Expired: past the deadline, unanswered, and no outcome out (a refund left behind by a completed payment isn't). */
fun expiredHolds(step: String, heard: Heard): Boolean = unanswered(step, heard) && !outcomeOut(heard)

/** Cleared: the step answered after all, and it had expired, so its timeout fault was raised. */
fun clearedHolds(step: String, heard: Heard): Boolean = !unanswered(step, heard) && heard.expired(step)

// ---- What each rule emits. The trigger is the event the rule fired on; it carries the payment. ----

fun start(trigger: PaymentEvent) = WithdrawalRequested(trigger.payment)

fun nextStep(trigger: PaymentEvent) = DepositRequested(trigger.payment)

fun nothingToUndo(trigger: WithdrawalFailed) = PaymentFailed(trigger.payment, reason = trigger.reason)

fun done(trigger: PaymentEvent) = PaymentCompleted(trigger.payment)

fun compensate(trigger: PaymentEvent) = RefundRequested(trigger.payment)

/**
 * Undone: the refund posted, so the payment failed for the reason the deposit failed. A refund is only ever requested
 * after a DEPOSIT_FAILED, so it's there; if it isn't, the rule can't decide, and the payment becomes a fault.
 */
fun undone(trigger: PaymentEvent, heard: Heard): PaymentFailed {
    val depositFailed = heard.first<DepositFailed>()
        ?: throw IllegalStateException("FUNDS_REFUNDED for ${trigger.payment.id} without a DEPOSIT_FAILED")
    return PaymentFailed(trigger.payment, reason = depositFailed.reason)
}

fun expired(trigger: PaymentEvent, step: String) = PaymentExpired(trigger.payment, step = step)

/** The id of a step's timeout fault: deterministic, so `fault-cleared` can name it. */
fun timeoutFaultId(paymentId: String, step: String) = "$paymentId.${TriggerContainer.timeout(step)}"

/**
 * The step's timeout fault, for the operator. The control service publishes it itself (not by throwing) so that its
 * id is deterministic. It holds no records, so the resubmit tool leaves it alone: it's fixed in core checking or with
 * the card processor, not by resubmitting.
 */
fun timeoutFault(payment: Payment, step: String): FaultEvent {
    val ref = payment.id
    val advice = when (step) {
        Steps.WITHDRAWAL -> "core checking hasn't answered the withdrawal. Check its ledger for reference $ref; " +
            "if nothing was posted, post it there."
        Steps.REFUND -> "core checking hasn't answered the refund. Check its ledger for reference $ref; " +
            "if nothing was posted, post the refund there."
        else -> "the card processor hasn't answered the deposit. Check with it for reference $ref."
    }
    return FaultEvent(
        err = ErrorSnapshot(
            name = "StepTimedOut",
            message = "Payment $ref timed out on the $step: $advice A late answer clears this fault.",
        ),
    )
}

fun cleared(trigger: PaymentEvent, step: String) =
    FaultCleared(trigger.payment, faultId = timeoutFaultId(trigger.payment.id, step))

/** Thrown to turn the unit of work, with the payment's events, into a fault for the operator. */
class PaymentNeedsOperator(message: String) : RuntimeException(message)

/** What the operator must settle after a conflict: the outcome that's out, or will be, stands (L1 D9). */
fun conflictAdvice(payment: Payment, heard: Heard): String {
    val step = conflictingStep(heard) ?: "payment"
    val settle = when {
        step == Steps.WITHDRAWAL && PAYMENT_FAILED in heard ->
            "The payment failed and stays failed, but the withdrawal posted after all: return the money in core checking"
        step == Steps.WITHDRAWAL ->
            "The payment goes on with the posted withdrawal: check core checking's ledger"
        PAYMENT_FAILED in heard ->
            "The payment failed and stays failed, but the card was credited and the refund posted: settle it in core checking"
        else ->
            "The card was credited, so the payment completes: if a refund posts, reverse it in core checking"
    }
    return "Conflict on payment ${payment.id}: the $step answered both ways (heard ${heard.types.sorted()}). " +
        "$settle, reference ${payment.id}."
}

fun conflictFault(payment: Payment, heard: Heard): Nothing = throw PaymentNeedsOperator(conflictAdvice(payment, heard))

fun refundFailedFault(trigger: RefundFailed): Nothing =
    throw PaymentNeedsOperator(
        "Refund failed for payment ${trigger.payment.id} (${trigger.reason}): post the refund in core checking " +
            "with reference ${trigger.payment.id}."
    )
