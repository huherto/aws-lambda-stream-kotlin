package org.myorg.payments

import io.kotest.assertions.throwables.shouldThrow
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain
import org.junit.jupiter.api.Test

/** The rules' conditions in isolation. */
class RulesTest {

    private fun heard(vararg events: PaymentEvent) = Heard(events.toList())

    @Test
    fun `a step's exit and abort together are a conflict, except for the refund`() {
        // Arrange
        val withdrawal = heard(FundsWithdrawn(P7), WithdrawalFailed(P7, Reasons.REJECTED))
        val deposit = heard(FundsDeposited(P7), DepositFailed(P7, Reasons.CARD_DECLINED))
        val refund = heard(FundsRefunded(P7), RefundFailed(P7, Reasons.ACCOUNT_CLOSED))
        val calm = heard(FundsWithdrawn(P7), DepositFailed(P7, Reasons.CARD_DECLINED))

        // Act and assert
        conflict(withdrawal) shouldBe true
        conflict(deposit) shouldBe true
        conflict(refund) shouldBe false
        conflict(calm) shouldBe false
    }

    @Test
    fun `a step is unanswered until it hears its exit or its abort`() {
        // Arrange
        val nothing = heard(PaymentSubmitted(P7))
        val exit = heard(FundsDeposited(P7))
        val abort = heard(DepositFailed(P7, Reasons.CARD_DECLINED))

        // Act and assert
        unanswered(Steps.DEPOSIT, nothing) shouldBe true
        unanswered(Steps.DEPOSIT, exit) shouldBe false
        unanswered(Steps.DEPOSIT, abort) shouldBe false
    }

    @Test
    fun `the refund is still owed after REFUND_FAILED until FUNDS_REFUNDED`() {
        // Arrange
        val failed = heard(RefundFailed(P7, Reasons.ACCOUNT_CLOSED))
        val fixed = heard(RefundFailed(P7, Reasons.ACCOUNT_CLOSED), FundsRefunded(P7))

        // Act and assert
        refundStillOwed(failed) shouldBe true
        refundStillOwed(fixed) shouldBe false
    }

    @Test
    fun `success wins - a credited card completes, and blocks the refund and nothing-to-undo`() {
        // Arrange
        val declinedThenCredited = heard(FundsWithdrawn(P7), DepositFailed(P7, Reasons.CARD_DECLINED), FundsDeposited(P7))
        val rejectedThenPosted = heard(WithdrawalFailed(P7, Reasons.REJECTED), FundsWithdrawn(P7))

        // Act and assert
        doneHolds(declinedThenCredited) shouldBe true
        compensateHolds(declinedThenCredited) shouldBe false
        undoneHolds(heard(FundsRefunded(P7), FundsDeposited(P7))) shouldBe false
        nothingToUndoHolds(rejectedThenPosted) shouldBe false
        nextStepHolds(rejectedThenPosted) shouldBe true
    }

    @Test
    fun `an outcome out stops the steps, the refund fault and the expiries`() {
        // Arrange
        val failed = heard(WithdrawalFailed(P7, Reasons.REJECTED), PaymentFailed(P7, Reasons.REJECTED), FundsWithdrawn(P7))
        val completed = heard(DepositFailed(P7, Reasons.CARD_DECLINED), RefundFailed(P7, Reasons.ACCOUNT_CLOSED), PaymentCompleted(P7))

        // Act and assert
        outcomeOut(failed) shouldBe true
        nextStepHolds(failed) shouldBe false
        compensateHolds(heard(DepositFailed(P7, Reasons.CARD_DECLINED), PaymentCompleted(P7))) shouldBe false
        refundStillOwed(completed) shouldBe false
        expiredHolds(Steps.REFUND, heard(DepositFailed(P7, Reasons.CARD_DECLINED), PaymentCompleted(P7))) shouldBe false
    }

    @Test
    fun `cleared holds once the step answered and its expiry was heard, in either order`() {
        // Arrange
        val expiredOnly = heard(PaymentExpired(P7, Steps.DEPOSIT))
        val both = heard(FundsDeposited(P7), PaymentExpired(P7, Steps.DEPOSIT))
        val otherStep = heard(FundsDeposited(P7), PaymentExpired(P7, Steps.WITHDRAWAL))

        // Act and assert
        clearedHolds(Steps.DEPOSIT, expiredOnly) shouldBe false
        clearedHolds(Steps.DEPOSIT, both) shouldBe true
        clearedHolds(Steps.DEPOSIT, otherStep) shouldBe false
        cleared(FundsDeposited(P7), Steps.DEPOSIT).faultId shouldBe "p-7.timeout-deposit"
    }

    @Test
    fun `the conflict's advice says which outcome stands and what to settle`() {
        // Arrange
        val lateWithdrawal = heard(WithdrawalFailed(P7, Reasons.REJECTED), PaymentFailed(P7, Reasons.REJECTED), FundsWithdrawn(P7))
        val lateCredit = heard(DepositFailed(P7, Reasons.CARD_DECLINED), FundsDeposited(P7))

        // Act
        val withdrawal = conflictAdvice(P7, lateWithdrawal)
        val deposit = conflictAdvice(P7, lateCredit)

        // Assert
        withdrawal shouldContain "the withdrawal answered both ways"
        withdrawal shouldContain "return the money in core checking, reference p-7"
        deposit shouldContain "the deposit answered both ways"
        deposit shouldContain "the payment completes"
    }

    @Test
    fun `undone copies the deposit's reason, and can't decide without it`() {
        // Arrange
        val withCause = heard(DepositFailed(P7, Reasons.CARD_DECLINED), FundsRefunded(P7))
        val withoutCause = heard(FundsRefunded(P7))

        // Act
        val failed = undone(FundsRefunded(P7), withCause)

        // Assert
        failed.reason shouldBe Reasons.CARD_DECLINED
        shouldThrow<IllegalStateException> { undone(FundsRefunded(P7), withoutCause) }
    }
}
