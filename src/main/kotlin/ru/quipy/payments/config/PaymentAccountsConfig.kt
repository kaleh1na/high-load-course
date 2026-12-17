package ru.quipy.payments.config

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.MeterRegistry
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.context.properties.bind.Bindable
import org.springframework.boot.context.properties.bind.Binder
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.core.env.Environment
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.logic.*
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.*


@Configuration
class PaymentAccountsConfig {
    companion object {
        private val logger = LoggerFactory.getLogger(PaymentAccountsConfig::class.java)
        private val javaClient = HttpClient.newBuilder().build()
        private val mapper = ObjectMapper().registerKotlinModule().registerModules(JavaTimeModule())
    }

    @Value("\${payment.hostPort}")
    lateinit var paymentProviderHostPort: String

    @Value("\${payment.service-name}")
    lateinit var serviceName: String

    @Value("\${payment.token}")
    lateinit var token: String

    @Value("#{'\${payment.accounts}'.split(',')}")
    lateinit var allowedAccounts: List<String>

    @Bean
    fun accountAdapters(
        paymentService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
        registry: MeterRegistry,
        environment: Environment,
        @Value("\${payment.worker-count}") workerCount: Int,
        stageMetrics: PaymentStageMetrics? = null
    ): List<PaymentExternalSystemAdapter> {
        val asyncAccounts = environment.getProperty("payment.async-accounts", "")
            .split(',').map(String::trim).toSet()
        val asyncWaitingCapacity = environment.getProperty(
            "payment.async-waiting-capacity", Int::class.javaObjectType, 2000
        )
        val accountsP99 = Binder.get(environment)
            .bind("payment.accounts-p99", Bindable.mapOf(String::class.java, Duration::class.java))
            .orElse(emptyMap())
        val admissionBursts = Binder.get(environment)
            .bind("payment.admission-burst", Bindable.mapOf(String::class.java, Int::class.javaObjectType))
            .orElse(emptyMap())
        val callTimeouts = Binder.get(environment)
            .bind("payment.call-timeout", Bindable.mapOf(String::class.java, Duration::class.java))
            .orElse(emptyMap())
        val maxAttempts = environment.getProperty("payment.retry.max-attempts", Int::class.javaObjectType, 4)
        val retryInitialDelay = environment.getProperty("payment.retry.initial-delay", Duration::class.java, Duration.ofMillis(5))
        val retryMultiplier = environment.getProperty("payment.retry.multiplier", Double::class.javaObjectType, 2.0)
        val request = HttpRequest.newBuilder()
            .uri(URI("http://${paymentProviderHostPort}/external/accounts?serviceName=$serviceName&token=$token"))
            .GET()
            .build()

        val resp = javaClient.send(request, HttpResponse.BodyHandlers.ofString())

        println("\nPayment accounts list:")
        return mapper.readValue<List<PaymentAccountProperties>>(
            resp.body(),
            mapper.typeFactory.constructCollectionType(List::class.java, PaymentAccountProperties::class.java)
        )
            .filter { it.accountName in allowedAccounts }
            .map { it.copy(enabled = true) }
            .onEach(::println)
            .map {
                val processingP99 = accountsP99[it.accountName] ?: it.averageProcessingTime.also { average ->
                    logger.warn("Missing p99 for account {}: using average processing time {}. Deadline estimates may be optimistic.", it.accountName, average)
                }
                PaymentExternalSystemAdapterImpl(
                    it,
                    paymentService,
                    paymentProviderHostPort,
                    token,
                    processingP99,
                    workerCount,
                    registry,
                    admissionBurst = admissionBursts[it.accountName],
                    callTimeout = callTimeouts[it.accountName],
                    maxAttempts = environment.getProperty("payment.retry.accounts.${it.accountName}.max-attempts", Int::class.javaObjectType, maxAttempts),
                    retryInitialDelay = retryInitialDelay,
                    retryMultiplier = retryMultiplier,
                    asyncClient = javaClient.takeIf { _ -> it.accountName in asyncAccounts },
                    asyncWaitingCapacity = asyncWaitingCapacity,
                    stageMetrics = stageMetrics
                )
            }
    }
}
