package io.github.dlachouette.teamcity.github.report

import com.intellij.openapi.diagnostic.Logger
import io.github.dlachouette.teamcity.github.web.BridgeMetrics
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadFactory
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
 * Scans the durable registry and hands only bounded identity keys to workers.
 * Requests stay in the registry, so a full executor queue never drops a
 * terminal result and a restart does not depend on an in-memory work list.
 */
internal class CheckRunPublicationDispatcher(
    private val registry: OpenCheckRunRegistry,
    private val metrics: BridgeMetrics,
    private val process: (OpenCheckRunRegistry.Entry) -> CheckRunPublicationAttempt,
    workerCount: Int = DEFAULT_WORKER_COUNT,
    queueCapacity: Int = DEFAULT_QUEUE_CAPACITY,
    private val pollIntervalMs: Long = DEFAULT_POLL_INTERVAL_MS,
    private val nowMillis: () -> Long = System::currentTimeMillis,
) : AutoCloseable {

    private val workerCount = workerCount.also { require(it > 0) }
    private val queueCapacity = queueCapacity.also { require(it > 0) }
    private val submitted = java.util.concurrent.ConcurrentHashMap.newKeySet<Long>()
    private val workerSequence = AtomicInteger()
    private val executor = ThreadPoolExecutor(
        workerCount,
        workerCount,
        0L,
        TimeUnit.MILLISECONDS,
        ArrayBlockingQueue(queueCapacity),
        ThreadFactory { task ->
            Thread(task, "teamcity-github-check-run-${workerSequence.incrementAndGet()}").apply { isDaemon = true }
        },
        ThreadPoolExecutor.AbortPolicy(),
    )
    private val poller = java.util.concurrent.Executors.newSingleThreadScheduledExecutor { task ->
        Thread(task, "teamcity-github-check-run-dispatch").apply { isDaemon = true }
    }
    @Volatile
    private var closed = false

    private val pollTask = poller.scheduleWithFixedDelay(
        { runCatching { dispatchReady() }.onFailure { LOG.warn("Check Run dispatch scan failed: ${it.message}", it) } },
        0L,
        pollIntervalMs,
        TimeUnit.MILLISECONDS,
    )

    init {
        LOG.info("Started Check Run publication dispatcher with $workerCount workers and queue capacity $queueCapacity")
        updateBacklogGauge()
    }

    /** A hint only: the fixed poller coalesces any number of callback wakes. */
    fun wake() {
        updateBacklogGauge()
    }

    private fun dispatchReady() {
        if (closed) return
        val outstandingLimit = workerCount + queueCapacity
        val available = (outstandingLimit - submitted.size).coerceAtLeast(0)
        if (available == 0) {
            updateBacklogGauge()
            return
        }
        val candidates = registry.pendingPublicationEntries(nowMillis(), submitted, available)
        candidates.forEach { entry ->
            val id = entry.promotionId
            if (!submitted.add(id)) return@forEach
            try {
                executor.execute { processOne(id) }
            } catch (_: RejectedExecutionException) {
                // The durable intent remains in the registry and is found on a
                // later scan. There is deliberately no caller-runs fallback.
                submitted.remove(id)
            }
        }
        updateBacklogGauge()
    }

    private fun processOne(promotionId: Long) {
        try {
            val before = registry.entry(promotionId) ?: return
            val intent = before.publicationIntent ?: return
            val now = nowMillis()
            if (intent.nextAttemptAtMillis > now) return
            val retry = intent.attempts > 0
            if (retry) metrics.inc(BridgeMetrics.CHECK_RUN_PUBLICATION_RETRIES)
            else {
                val queueDelay = (now - intent.queuedAtMillis).coerceAtLeast(0L)
                metrics.inc(BridgeMetrics.CHECK_RUN_PUBLICATION_LATENCY_MS_SUM, queueDelay)
                metrics.inc(BridgeMetrics.CHECK_RUN_PUBLICATION_LATENCY_MS_COUNT)
            }
            if (!registry.updatePublicationIntent(promotionId, intent.generation) {
                    it.copy(attempts = it.attempts + 1, nextAttemptAtMillis = now, lastError = null)
                }
            ) return

            val current = registry.entry(promotionId) ?: return
            val currentIntent = current.publicationIntent ?: return
            if (currentIntent.generation != intent.generation) return

            val startedAt = nowMillis()
            val outcome = try {
                process(current)
            } catch (e: Exception) {
                LOG.warn("Check Run worker failed for promotion $promotionId: ${e.message}", e)
                CheckRunPublicationAttempt.RETRYABLE_FAILURE
            } finally {
                val elapsed = (nowMillis() - startedAt).coerceAtLeast(0L)
                metrics.inc(BridgeMetrics.CHECK_RUN_PUBLICATION_ATTEMPT_MS_SUM, elapsed)
                metrics.inc(BridgeMetrics.CHECK_RUN_PUBLICATION_ATTEMPT_MS_COUNT)
            }

            if (outcome == CheckRunPublicationAttempt.PERMANENT_REJECTION) {
                metrics.inc(BridgeMetrics.CHECK_RUN_PUBLICATION_FAILURES)
            }
            val after = registry.entry(promotionId) ?: return
            val pending = after.publicationIntent ?: return
            if (pending.generation != intent.generation) return // a newer lifecycle event superseded this attempt
            when (outcome) {
                CheckRunPublicationAttempt.ACKNOWLEDGED -> {
                    // A worker must durably acknowledge before returning success.
                    defer(promotionId, pending, "worker returned without acknowledging the durable intent", blocked = false)
                    metrics.inc(BridgeMetrics.CHECK_RUN_PUBLICATION_FAILURES)
                }
                CheckRunPublicationAttempt.RETRYABLE_FAILURE -> {
                    defer(promotionId, pending, "publication attempt failed", blocked = false)
                    metrics.inc(BridgeMetrics.CHECK_RUN_PUBLICATION_FAILURES)
                }
                CheckRunPublicationAttempt.PERMANENT_REJECTION -> Unit // its generation was already retired
                CheckRunPublicationAttempt.BLOCKED -> {
                    defer(promotionId, pending, "publication is blocked by current configuration or identity", blocked = true)
                }
            }
        } finally {
            submitted.remove(promotionId)
            updateBacklogGauge()
        }
    }

    private fun defer(
        promotionId: Long,
        intent: DurableCheckRunPublicationIntent,
        reason: String,
        blocked: Boolean,
    ) {
        val delay = if (blocked) BLOCKED_RECHECK_MS else retryDelay(intent.attempts)
        registry.updatePublicationIntent(promotionId, intent.generation) {
            it.copy(nextAttemptAtMillis = nowMillis() + delay, lastError = reason)
        }
    }

    private fun retryDelay(attempts: Int): Long {
        val exponent = attempts.coerceIn(0, MAX_BACKOFF_EXPONENT)
        return (INITIAL_RETRY_DELAY_MS shl exponent).coerceAtMost(MAX_RETRY_DELAY_MS)
    }

    private fun updateBacklogGauge() {
        metrics.setGauge(BridgeMetrics.CHECK_RUN_PUBLICATION_BACKLOG, registry.publicationIntentCount().toLong())
    }

    override fun close() {
        if (closed) return
        closed = true
        pollTask.cancel(false)
        poller.shutdownNow()
        executor.shutdown()
        try {
            if (!executor.awaitTermination(SHUTDOWN_WAIT_MS, TimeUnit.MILLISECONDS)) {
                executor.shutdownNow()
                executor.awaitTermination(SHUTDOWN_WAIT_MS, TimeUnit.MILLISECONDS)
            }
        } catch (_: InterruptedException) {
            executor.shutdownNow()
            Thread.currentThread().interrupt()
        }
        registry.flush()
        updateBacklogGauge()
        LOG.info("Stopped Check Run publication dispatcher; durable intents remain in the registry")
    }

    companion object {
        const val DEFAULT_WORKER_COUNT: Int = 4
        const val DEFAULT_QUEUE_CAPACITY: Int = 64
        const val DEFAULT_POLL_INTERVAL_MS: Long = 100L
        const val INITIAL_RETRY_DELAY_MS: Long = 1_000L
        const val MAX_RETRY_DELAY_MS: Long = 60_000L
        const val BLOCKED_RECHECK_MS: Long = 10_000L
        const val MAX_BACKOFF_EXPONENT: Int = 6
        const val SHUTDOWN_WAIT_MS: Long = 5_000L

        private val LOG = Logger.getInstance(CheckRunPublicationDispatcher::class.java.name)
    }
}
