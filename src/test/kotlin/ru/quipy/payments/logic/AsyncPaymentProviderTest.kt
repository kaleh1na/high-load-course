package ru.quipy.payments.logic

import com.sun.net.httpserver.HttpServer
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.mockito.Mockito.mock
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.net.InetSocketAddress
import java.net.http.HttpClient
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

class AsyncPaymentProviderTest {
    @Test
    fun `one worker can submit two payments while both responses are pending`() {
        @Suppress("UNCHECKED_CAST")
        val events = mock(EventSourcingService::class.java) { null }
            as EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>
        val arrivals = CountDownLatch(2)
        val reply = CountDownLatch(1)
        val executor = Executors.newFixedThreadPool(2)
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.executor = executor
        server.createContext("/external/process") { exchange ->
            exchange.use {
                arrivals.countDown()
                reply.await(5, TimeUnit.SECONDS)
                val body = """{"transactionId":"tx","paymentId":"payment","result":true}""".toByteArray()
                exchange.sendResponseHeaders(200, body.size.toLong())
                exchange.responseBody.write(body)
            }
        }
        server.start()
        val registry = SimpleMeterRegistry()
        try {
            val adapter = PaymentExternalSystemAdapterImpl(
                PaymentAccountProperties("test", "acc-12", 2, 20, 30, Duration.ofSeconds(1), true),
                events, "127.0.0.1:${server.address.port}", "test", Duration.ofSeconds(1), 1, registry,
                asyncClient = HttpClient.newHttpClient(),
                stageMetrics = PaymentStageMetrics(registry)
            )
            val startedAt = now()
            val payments = List(2) {
                adapter.performPaymentAsync(UUID.randomUUID(), 30, startedAt, startedAt + 10_000)
                    .toCompletableFuture()
            }

            assertTrue(arrivals.await(5, TimeUnit.SECONDS))
            payments.forEach { assertFalse(it.isDone) }
            assertEquals(2L, registry.get("payment_stage_duration").tags("stage", "submission", "part", "store").timer().count())
            assertEquals(0L, registry.get("payment_stage_duration").tags("stage", "result", "part", "wait").timer().count())
            reply.countDown()
            payments.forEach { it.get(5, TimeUnit.SECONDS) }
            assertEquals(2L, registry.get("payment_provider_request_duration").timer().count())
            assertEquals(2L, registry.get("payment_stage_duration").tags("stage", "result", "part", "store").timer().count())
        } finally {
            reply.countDown()
            server.stop(0)
            executor.shutdownNow()
            registry.close()
        }
    }
}
