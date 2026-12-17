package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.stereotype.Component
import java.util.concurrent.TimeUnit

@Component
@ConditionalOnProperty(name = ["payment.stage-metrics.enabled"], havingValue = "true")
class PaymentStageMetrics(registry: MeterRegistry) {
    val creation = Stage(registry, "create")
    val submission = Stage(registry, "submission")
    val result = Stage(registry, "result")

    class Stage(registry: MeterRegistry, stage: String) {
        private val wait = timer(registry, stage, "wait")
        private val store = timer(registry, stage, "store")

        fun <T> measure(queuedAt: Long, operation: () -> T): T {
            val startedAt = System.nanoTime()
            wait.record(startedAt - queuedAt, TimeUnit.NANOSECONDS)
            try {
                return operation()
            } finally {
                store.record(System.nanoTime() - startedAt, TimeUnit.NANOSECONDS)
            }
        }

        private fun timer(registry: MeterRegistry, stage: String, part: String): Timer =
            Timer.builder("payment_stage_duration")
                .description("Time spent waiting in the shop or executing a payment event-store call")
                .tags("stage", stage, "part", part)
                .publishPercentileHistogram()
                .register(registry)
    }
}
