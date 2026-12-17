package ru.quipy.payments.logic

import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import java.time.Duration
import java.util.*
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage


@Service
class PaymentSystemImpl(
    private val paymentAccounts: List<PaymentExternalSystemAdapter>
) : PaymentService {
    companion object {
        val logger = LoggerFactory.getLogger(PaymentSystemImpl::class.java)
    }

    override fun reservePayment(deadline: Long): PaymentReservation {
        val reservations = mutableListOf<PaymentReservation>()
        try {
            for (account in paymentAccounts) {
                reservations += account.tryReservePayment(deadline)
            }
            val estimatedMillis = reservations.sumOf { it.estimatedMillis }
            val retryAfter = reservations.maxOfOrNull { it.retryAfter } ?: Duration.ZERO
            val remainingMillis = deadline.toDouble() - now()
            if (estimatedMillis > remainingMillis) {
                throw PaymentRejectedException(retryAfter, "Payment cannot meet its deadline")
            }
            return PaymentReservation(estimatedMillis, retryAfter) {
                reservations.forEach { it.close() }
            }
        } catch (e: Throwable) {
            reservations.forEach { it.close() }
            throw e
        }
    }

    override fun submitPaymentRequest(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long
    ): CompletionStage<Unit> {
        val completed: CompletionStage<Unit> = CompletableFuture.completedFuture(Unit)
        return paymentAccounts.fold(completed) { previous, account ->
            previous.thenCompose { account.performPaymentAsync(paymentId, amount, paymentStartedAt, deadline) }
        }
    }
}
