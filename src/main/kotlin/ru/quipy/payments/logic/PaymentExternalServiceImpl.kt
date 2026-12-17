package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.delay
import kotlinx.coroutines.future.await
import kotlinx.coroutines.future.future
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.common.utils.TokenBucketRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.io.InterruptedIOException
import java.net.SocketTimeoutException
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.util.*
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage
import java.util.concurrent.TimeUnit


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    processingP99: Duration,
    workerCount: Int,
    private val registry: MeterRegistry,
    private val admissionBurst: Int? = null,
    private val callTimeout: Duration? = null,
    private val maxAttempts: Int = 4,
    private val retryInitialDelay: Duration = Duration.ofMillis(5),
    private val retryMultiplier: Double = 2.0,
    private val asyncClient: HttpClient? = null,
    asyncWaitingCapacity: Int = Int.MAX_VALUE,
    private val stageMetrics: PaymentStageMetrics? = null,
) : PaymentExternalSystemAdapter {

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val emptyBody = RequestBody.create(null, ByteArray(0))
        val mapper = ObjectMapper().registerKotlinModule()
        private const val RESULT_RESERVE_MILLIS = 500L
        private val retryableErrorMessages = setOf("Temporary error")
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests

    init {
        require(callTimeout == null || callTimeout.toMillis() > 0)
        require(maxAttempts > 0)
    }

    private val client = OkHttpClient.Builder()
        .retryOnConnectionFailure(callTimeout == null)
        .build()
    private val rateLimiter = SlidingWindowRateLimiter(rateLimitPerSec.toLong(), Duration.ofSeconds(1))
    private val ongoingWindow = Semaphore(parallelRequests)
    @OptIn(ExperimentalCoroutinesApi::class)
    private val eventStoreDispatcher = asyncClient?.let { Dispatchers.IO.limitedParallelism(workerCount) }
    private val asyncScope = asyncClient?.let { CoroutineScope(Dispatchers.Default) }
    private val paymentLoadManager = PaymentLoadManager(
        properties, processingP99, if (asyncClient == null) workerCount else parallelRequests,
        waitingCapacity = if (asyncClient == null) Int.MAX_VALUE else asyncWaitingCapacity
    )
    // Keep the short-deadline burst; bank extra permits only for time beyond this reserve.
    private val admissionReserveMillis = maxOf(2_500L, processingP99.toMillis())
    private val admissionLimiter = admissionBurst?.let {
        TokenBucketRateLimiter(rateLimitPerSec, it, 1, TimeUnit.SECONDS)
    }
    private val requestDuration = Timer.builder("payment_provider_request_duration")
        .description("Payment provider HTTP request duration including response body reading")
        .tags("service", serviceName, "account", accountName)
        .publishPercentileHistogram()
        .register(registry)
    private val requestsStarted = asyncClient?.let {
        Counter.builder("payment_provider_requests_started")
            .description("HTTP attempts started by the asynchronous payment client")
            .tags("service", serviceName, "account", accountName)
            .register(registry)
    }
    private val retryCounters = (2..maxAttempts).associateWith { attempt ->
        Counter.builder("payment_provider_retries")
            .description("Repeat HTTP attempts to the payment provider after a temporary error or timeout")
            .tags("service", serviceName, "account", accountName, "attempt", attempt.toString())
            .register(registry)
    }

    override fun tryReservePayment(deadline: Long): PaymentReservation {
        val reservation = paymentLoadManager.tryReserve(deadline)
            ?: throw PaymentRejectedException(paymentLoadManager.retryAfter, "Payment cannot meet its deadline")
        val delay = admissionBurst?.let { baseBurst ->
            val extraMillis = (deadline - now() - admissionReserveMillis).coerceAtLeast(0)
            val capacity = (baseBurst + extraMillis / 1000.0 * rateLimitPerSec).toInt()
            admissionLimiter?.tryAcquire(capacity)
        }
        if (delay != null) {
            reservation.close()
            throw PaymentRejectedException(delay, "Payment admission rate exceeded")
        }
        return reservation
    }

    override fun performPaymentAsync(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long
    ): CompletionStage<Unit> {
        val queuedAt = if (stageMetrics != null) System.nanoTime() else 0L
        return asyncScope?.future {
            performPayment(paymentId, amount, paymentStartedAt, deadline, queuedAt)
        } ?: CompletableFuture.completedFuture(runBlocking {
            performPayment(paymentId, amount, paymentStartedAt, deadline, queuedAt)
        })
    }

    private suspend fun performPayment(
        paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long, queuedAt: Long
    ) {
        ongoingWindow.withPermit { submitPayment(paymentId, amount, paymentStartedAt, deadline, queuedAt) }
    }

    private suspend fun submitPayment(
        paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long, queuedAt: Long
    ) {
        val transactionId = UUID.randomUUID()
        try {
            logger.debug("[$accountName] Submitting payment request for payment $paymentId")

            // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
            // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
            writePaymentEvent(stageMetrics?.submission, queuedAt) {
                paymentESService.update(paymentId) {
                    it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
                }
            }

            logger.debug("[$accountName] Submit: $paymentId , txId: $transactionId")

            val request = Request.Builder().run {
                url("http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount")
                post(emptyBody)
            }.build()

            awaitRatePermit(deadline)
            paymentLoadManager.startProcessing().use {
                val body = executeWithRetries(request, deadline, transactionId, paymentId)

                // Здесь мы обновляем состояние оплаты в зависимости от результата в базе данных оплат.
                // Это требуется сделать ВО ВСЕХ ИСХОДАХ (успешная оплата / неуспешная / ошибочная ситуация)
                writePaymentEvent(stageMetrics?.result) {
                    paymentESService.update(paymentId) {
                        it.logProcessing(body.result, now(), transactionId, reason = body.message)
                    }
                }
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            when {
                e.isRequestTimeout() -> {
                    logger.error("[$accountName] Payment timeout for txId: $transactionId, payment: $paymentId", e)
                    writePaymentEvent(stageMetrics?.result) {
                        paymentESService.update(paymentId) {
                            it.logProcessing(false, now(), transactionId, reason = "Request timeout.")
                        }
                    }
                }

                else -> {
                    logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", e)

                    writePaymentEvent(stageMetrics?.result) {
                        paymentESService.update(paymentId) {
                            it.logProcessing(false, now(), transactionId, reason = e.message)
                        }
                    }
                }
            }
        }
    }

    private suspend fun writePaymentEvent(
        stage: PaymentStageMetrics.Stage?,
        queuedAt: Long = if (stage != null) System.nanoTime() else 0L,
        write: () -> Unit
    ) {
        val dispatcher = eventStoreDispatcher
        val operation = if (stage == null) write else ({ stage.measure(queuedAt, write) })
        if (dispatcher == null) operation() else withContext(dispatcher) { operation() }
    }

    private fun remainingHttpMillis(deadline: Long): Long =
        deadline - now() - if (callTimeout != null) RESULT_RESERVE_MILLIS else 0L

    private suspend fun awaitRatePermit(deadline: Long, minimumMillis: Long = 1L) {
        while (remainingHttpMillis(deadline) >= minimumMillis) {
            if (rateLimiter.tick()) return
            delay(10)
        }
        throw SocketTimeoutException("Payment deadline reached while waiting for rate limit")
    }

    private suspend fun executeWithRetries(
        request: Request,
        deadline: Long,
        transactionId: UUID,
        paymentId: UUID,
    ): ExternalSysResponse {
        var attempt = 1
        var retryDelayMillis = retryInitialDelay.toMillis()
        while (true) {
            var minimumMillis = 1L
            try {
                val (responseCode, responseBody) = executeAttempt(request, deadline, attempt)
                val body = try {
                    mapper.readValue(responseBody, ExternalSysResponse::class.java)
                } catch (e: Exception) {
                    logger.error("[$accountName] [ERROR] Payment processed for txId: $transactionId, payment: $paymentId, result code: $responseCode, reason: $responseBody")
                    ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, e.message)
                }

                logger.debug("[$accountName] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${body.result}, message: ${body.message}")
                if (body.result) return body
                if (attempt >= maxAttempts || !isRetryable(responseCode, body)) return body
                if (retryDelayMillis >= remainingHttpMillis(deadline)) return body
                delay(retryDelayMillis)
                retryDelayMillis = (retryDelayMillis * retryMultiplier).toLong()
            } catch (e: InterruptedIOException) {
                if (callTimeout == null || !e.isRequestTimeout() || attempt >= maxAttempts) throw e
                minimumMillis = requestAverageProcessingTime.toMillis().coerceAtLeast(1L)
            }
            awaitRatePermit(deadline, minimumMillis)
            attempt++
        }
    }

    private suspend fun executeAttempt(
        request: Request,
        deadline: Long,
        attempt: Int,
    ): Pair<Int, String?> {
        val remainingMillis = remainingHttpMillis(deadline)
        val timeoutMillis = if (callTimeout != null && attempt < maxAttempts) minOf(callTimeout.toMillis(), remainingMillis) else remainingMillis
        if (timeoutMillis <= 0) throw SocketTimeoutException("Payment deadline reached")
        retryCounters[attempt]?.increment()
        val sample = Timer.start(registry)
        try {
            if (asyncClient != null) {
                val httpRequest = HttpRequest.newBuilder(request.url.toUri())
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build()
                val response = withTimeoutOrNull(timeoutMillis) {
                    requestsStarted?.increment()
                    asyncClient.sendAsync(httpRequest, HttpResponse.BodyHandlers.ofString()).await()
                } ?: throw SocketTimeoutException("Payment deadline reached during HTTP call")
                return response.statusCode() to response.body()
            }
            val call = client.newCall(request)
            call.timeout().timeout(timeoutMillis, TimeUnit.MILLISECONDS)
            return call.execute().use { response ->
                response.code to response.body?.string()
            }
        } catch (e: HttpTimeoutException) {
            throw SocketTimeoutException(e.message).apply { initCause(e) }
        } finally {
            sample.stop(requestDuration)
        }
    }

    private fun isRetryable(responseCode: Int, body: ExternalSysResponse): Boolean =
        responseCode == 200 && !body.result && body.message in retryableErrorMessages

    private fun Throwable.isRequestTimeout(): Boolean =
        this is SocketTimeoutException || (this is InterruptedIOException && message == "timeout")

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()
