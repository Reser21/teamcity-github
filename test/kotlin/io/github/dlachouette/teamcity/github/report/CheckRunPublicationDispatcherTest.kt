package io.github.dlachouette.teamcity.github.report

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import io.github.dlachouette.teamcity.github.api.CheckRunConclusion
import io.github.dlachouette.teamcity.github.api.CheckRunRequest
import io.github.dlachouette.teamcity.github.api.CheckRunStatus
import io.github.dlachouette.teamcity.github.api.GitHubClient
import io.github.dlachouette.teamcity.github.api.RepoCoords
import io.github.dlachouette.teamcity.github.testsupport.LoggerBootstrap
import io.github.dlachouette.teamcity.github.web.BridgeMetrics
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.net.InetSocketAddress
import java.nio.file.Path
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

class CheckRunPublicationDispatcherTest {
    init { LoggerBootstrap.install() }

    private val repo = RepoCoords("owner", "repo")

    @Test
    fun `lifecycle callbacks return while a same-promotion POST is stalled and terminal state wins`(@TempDir tmp: Path) {
        LocalCheckRunHttpServer(holdPosts = true).use { server ->
            val registry = OpenCheckRunRegistry(tmp.resolve("runs.tsv").toFile()).also { assertTrue(it.load()) }
            val coordinator = CheckRunLifecycleCoordinator(registry, configuredClient())
            val identity = identity(101)
            val callbackPool = Executors.newSingleThreadExecutor()
            val dispatcher = dispatcher(registry, coordinator, server, workerCount = 1, queueCapacity = 2)
            try {
                assertTrue(coordinator.enqueuePublication(identity, repo, request(identity, CheckRunStatus.QUEUED), "queued"))
                assertTrue(server.postsEntered.await(WAIT_SECONDS, TimeUnit.SECONDS), "worker should reach the controlled POST")
                await(WAIT_SECONDS) {
                    server.metrics.renderPrometheus().contains("bridge_check_run_publication_backlog 1")
                }

                val started = callbackPool.submit<Boolean> {
                    coordinator.enqueuePublication(identity, repo, request(identity, CheckRunStatus.IN_PROGRESS), "started")
                }
                assertTrue(started.get(1, TimeUnit.SECONDS), "start callback must not wait on the stalled HTTP request")
                val finished = callbackPool.submit<Boolean> {
                    coordinator.enqueuePublication(identity, repo, request(identity, CheckRunStatus.COMPLETED), "finished")
                }
                assertTrue(finished.get(1, TimeUnit.SECONDS), "finish callback must not wait on the stalled HTTP request")
                assertEquals(CheckRunStatus.COMPLETED, registry.entry(identity.promotionId)?.publicationIntent?.request?.status)

                server.releasePosts()
                await(WAIT_SECONDS) {
                    val current = registry.entry(identity.promotionId)
                    current?.createPhase == CheckRunCreatePhase.COMPLETED && current.publicationIntent == null
                }
                assertEquals(1, server.postCount.get(), "the promotion creates one Check Run")
                assertEquals(1, server.patchCount.get(), "the coalesced terminal intent updates the created Check Run")
                assertEquals(CheckRunStatus.COMPLETED, server.remoteStatus(identity.headSha))

                assertTrue(coordinator.enqueuePublication(identity, repo, request(identity, CheckRunStatus.QUEUED), "late-queued"))
                assertEquals(CheckRunStatus.COMPLETED, registry.entry(identity.promotionId)?.desiredStatus)
                assertNull(registry.entry(identity.promotionId)?.publicationIntent)
            } finally {
                server.releasePosts()
                dispatcher.close()
                callbackPool.shutdownNow()
            }
        }
    }

    @Test
    fun `an in-flight history POST cannot acknowledge a newer queue cancellation`(@TempDir tmp: Path) =
        historyWriteRace(tmp, assignedRun = false)

    @Test
    fun `an in-flight history PATCH cannot acknowledge a newer queue cancellation`(@TempDir tmp: Path) =
        historyWriteRace(tmp, assignedRun = true)

    @Test
    fun `a lost history POST and lost corrective PATCH recover after restarts without another POST or PATCH`(@TempDir tmp: Path) =
        historyWriteRace(tmp, assignedRun = false, loseHistoryResponse = true, loseCancellationResponse = true)

    @Test
    fun `a lost history PATCH is verified before publishing the newer cancellation`(@TempDir tmp: Path) =
        historyWriteRace(tmp, assignedRun = true, loseHistoryResponse = true)

    @Test
    fun `an in-flight real completion is not reopened like a history fallback`(@TempDir tmp: Path) =
        historyWriteRace(tmp, assignedRun = true, knownCompletion = true)

    private fun historyWriteRace(
        tmp: Path,
        assignedRun: Boolean,
        loseHistoryResponse: Boolean = false,
        loseCancellationResponse: Boolean = false,
        knownCompletion: Boolean = false,
    ) {
        val historyOrigin = if (knownCompletion) CheckRunPublicationOrigin.LIFECYCLE else CheckRunPublicationOrigin.FALLBACK
        LocalCheckRunHttpServer(
            holdPosts = !assignedRun,
            holdPatches = assignedRun,
            ambiguousFirstPost = !assignedRun && loseHistoryResponse,
            ambiguousPatchNumbers = buildSet {
                if (assignedRun && loseHistoryResponse) add(1)
                if (loseCancellationResponse) add(if (assignedRun) 2 else 1)
            },
        ).use { server ->
            val file = tmp.resolve("runs.tsv").toFile()
            val registry = OpenCheckRunRegistry(file).also { assertTrue(it.load()) }
            val coordinator = CheckRunLifecycleCoordinator(registry, configuredClient())
            val identity = identity(106)
            val queued = request(identity, CheckRunStatus.QUEUED)
            val success = request(identity, CheckRunStatus.COMPLETED)
            val cancelled = success.copy(conclusion = CheckRunConclusion.CANCELLED, outputTitle = "Cancelled before start")
            if (assignedRun) {
                assertTrue(coordinator.publish(identity, "test-token", repo, queued, server.apiBase, "queued"))
            }
            assertTrue(coordinator.enqueuePublication(identity, repo, success, "completed (success)", origin = historyOrigin))
            val fallbackGeneration = registry.entry(identity.promotionId)!!.publicationIntent!!.generation

            val pool = Executors.newFixedThreadPool(2)
            try {
                val worker = pool.submit<CheckRunPublicationAttempt> {
                    coordinator.processPublication(identity, "test-token", repo, server.apiBase)
                }
                val requestEntered = if (assignedRun) server.patchEntered else server.postsEntered
                assertTrue(requestEntered.await(WAIT_SECONDS, TimeUnit.SECONDS))
                assertTrue(pool.submit<Boolean> {
                    coordinator.enqueuePublication(
                        identity, repo, cancelled, "queue-removed/cancelled", origin = CheckRunPublicationOrigin.QUEUE_CANCELLATION,
                    )
                }.get(2, TimeUnit.SECONDS), "a held HTTP response must not block the callback")

                val pending = OpenCheckRunRegistry(file).also { assertTrue(it.load()) }.entry(identity.promotionId)!!.publicationIntent!!
                assertEquals(fallbackGeneration + 1, pending.generation)
                assertEquals(cancelled, pending.request)
                if (knownCompletion) assertNull(pending.inferredWrite)
                else assertEquals(InferredCheckRunWrite(fallbackGeneration, CheckRunConclusion.SUCCESS), pending.inferredWrite)

                server.releasePosts()
                server.releasePatches()
                assertEquals(
                    if (loseHistoryResponse) CheckRunPublicationAttempt.RETRYABLE_FAILURE else CheckRunPublicationAttempt.ACKNOWLEDGED,
                    worker.get(WAIT_SECONDS, TimeUnit.SECONDS),
                )
                assertEquals("success", server.remoteConclusion(identity.headSha))
                assertEquals(pending, registry.entry(identity.promotionId)?.publicationIntent)

                val restarted = OpenCheckRunRegistry(file).also { assertTrue(it.load()) }
                val recovery = CheckRunLifecycleCoordinator(restarted, configuredClient())
                assertEquals(
                    if (loseCancellationResponse) CheckRunPublicationAttempt.RETRYABLE_FAILURE else CheckRunPublicationAttempt.ACKNOWLEDGED,
                    recovery.processPublication(identity, "test-token", repo, server.apiBase),
                )
                if (loseCancellationResponse) {
                    assertTrue(restarted.entry(identity.promotionId)!!.pendingUpdate)
                    val afterSecondRestart = OpenCheckRunRegistry(file).also { assertTrue(it.load()) }
                    assertEquals(
                        CheckRunPublicationAttempt.ACKNOWLEDGED,
                        CheckRunLifecycleCoordinator(afterSecondRestart, configuredClient()).processPublication(
                            identity, "test-token", repo, server.apiBase,
                        ),
                    )
                }

                val settled = OpenCheckRunRegistry(file).also { assertTrue(it.load()) }.entry(identity.promotionId)!!
                assertEquals(CheckRunCreatePhase.COMPLETED, settled.createPhase)
                assertEquals(701L, settled.checkRunId)
                assertNull(settled.publicationIntent)
                assertEquals(1, server.postCount.get(), "a correction must never create a second run")
                assertEquals(1, server.remoteRunCount())
                assertEquals((if (assignedRun) 1 else 0) + (if (knownCompletion) 0 else 1), server.patchCount.get())
                assertEquals(if (knownCompletion) "success" else "cancelled", server.remoteConclusion(identity.headSha))
            } finally {
                server.releasePosts()
                server.releasePatches()
                pool.shutdownNow()
            }
        }
    }

    @Test
    fun `queue removal commits its local policy result before a racing finish callback`(@TempDir tmp: Path) {
        val registry = OpenCheckRunRegistry(tmp.resolve("runs.tsv").toFile()).also { assertTrue(it.load()) }
        val coordinator = CheckRunLifecycleCoordinator(registry, configuredClient())
        val identity = identity(102)
        val enteredRemoval = CountDownLatch(1)
        val allowRemoval = CountDownLatch(1)
        val finishStarted = CountDownLatch(1)
        val pool = Executors.newFixedThreadPool(2)

        try {
            val removal = pool.submit<Boolean> {
                coordinator.removeWithPolicyOutcomeDurable(
                    identity = identity,
                    outcome = CheckRunPolicyOutcome(
                        kind = PolicyOutcomeKind.FILTER_SKIP,
                        conclusion = CheckRunConclusion.SKIPPED,
                        outputTitle = "Skipped: draft PR",
                        outputSummary = "The queue policy removed this promotion.",
                    ),
                    repo = repo,
                    label = "queue-removed/filtered-skip",
                    removalVerified = { true },
                    removeFromQueue = {
                        enteredRemoval.countDown()
                        check(allowRemoval.await(WAIT_SECONDS, TimeUnit.SECONDS))
                    },
                )
            }
            assertTrue(enteredRemoval.await(WAIT_SECONDS, TimeUnit.SECONDS))
            val finish = pool.submit<Boolean> {
                finishStarted.countDown()
                coordinator.enqueuePublication(identity, repo, request(identity, CheckRunStatus.COMPLETED), "finished")
            }
            assertTrue(finishStarted.await(WAIT_SECONDS, TimeUnit.SECONDS))
            assertFalse(finish.isDone, "the finish callback waits only for the short local removal transaction")
            allowRemoval.countDown()

            assertTrue(removal.get(WAIT_SECONDS, TimeUnit.SECONDS))
            assertFalse(finish.get(WAIT_SECONDS, TimeUnit.SECONDS), "the committed policy result owns this promotion")
            val stored = registry.entry(identity.promotionId)!!
            assertTrue(stored.policyOutcome?.committed == true)
            assertEquals(CheckRunConclusion.SKIPPED, stored.publicationIntent?.request?.conclusion)
            assertEquals(CheckRunStatus.COMPLETED, stored.desiredStatus)
        } finally {
            allowRemoval.countDown()
            pool.shutdownNow()
        }
    }

    @Test
    fun `unrelated promotions publish concurrently on bounded workers`(@TempDir tmp: Path) {
        LocalCheckRunHttpServer(holdPosts = true, expectedPosts = 2).use { server ->
            val registry = OpenCheckRunRegistry(tmp.resolve("runs.tsv").toFile()).also { assertTrue(it.load()) }
            val coordinator = CheckRunLifecycleCoordinator(registry, configuredClient())
            val identities = listOf(identity(201), identity(202))
            identities.forEach { assertTrue(coordinator.enqueuePublication(it, repo, request(it, CheckRunStatus.QUEUED), "queued")) }
            val dispatcher = dispatcher(registry, coordinator, server, workerCount = 2, queueCapacity = 2)
            try {
                assertTrue(server.postsEntered.await(WAIT_SECONDS, TimeUnit.SECONDS), "both workers should reach GitHub concurrently")
                assertEquals(2, server.maxConcurrentPosts.get())
                server.releasePosts()
                await(WAIT_SECONDS) { registry.publicationIntentCount() == 0 }
                assertEquals(2, server.postCount.get())
                assertTrue(server.metrics.renderPrometheus().contains("bridge_check_run_publication_backlog 0"))
            } finally {
                server.releasePosts()
                dispatcher.close()
            }
        }
    }

    @Test
    fun `saturated worker queue leaves all durable intents for later dispatch`(@TempDir tmp: Path) {
        LocalCheckRunHttpServer(holdPosts = true).use { server ->
            val registry = OpenCheckRunRegistry(tmp.resolve("runs.tsv").toFile()).also { assertTrue(it.load()) }
            val coordinator = CheckRunLifecycleCoordinator(registry, configuredClient())
            val identities = (301L..305L).map(::identity)
            assertTrue(coordinator.enqueuePublication(identities.first(), repo, request(identities.first(), CheckRunStatus.QUEUED), "queued"))
            val dispatcher = dispatcher(registry, coordinator, server, workerCount = 1, queueCapacity = 1)
            try {
                assertTrue(server.postsEntered.await(WAIT_SECONDS, TimeUnit.SECONDS))
                identities.drop(1).forEach { identity ->
                    val callback = Executors.newSingleThreadExecutor()
                    try {
                        val queued = callback.submit<Boolean> {
                            coordinator.enqueuePublication(identity, repo, request(identity, CheckRunStatus.QUEUED), "queued")
                        }
                        assertTrue(queued.get(1, TimeUnit.SECONDS), "queue saturation must not move HTTP onto the callback")
                    } finally {
                        callback.shutdownNow()
                    }
                }
                assertEquals(5, registry.publicationIntentCount(), "the bounded in-memory queue does not own the durable work")
                await(WAIT_SECONDS) {
                    server.metrics.renderPrometheus().contains("bridge_check_run_publication_backlog 5")
                }
                server.releasePosts()
                await(WAIT_SECONDS) { registry.publicationIntentCount() == 0 }
                assertEquals(5, server.postCount.get())
                assertEquals(1, server.maxConcurrentPosts.get())
            } finally {
                server.releasePosts()
                dispatcher.close()
            }
        }
    }

    @Test
    fun `restart dispatches an intent persisted before any remote request`(@TempDir tmp: Path) {
        LocalCheckRunHttpServer().use { server ->
            val file = tmp.resolve("runs.tsv").toFile()
            val identity = identity(401)
            val initial = OpenCheckRunRegistry(file).also { assertTrue(it.load()) }
            val initialCoordinator = CheckRunLifecycleCoordinator(initial, configuredClient())
            assertTrue(initialCoordinator.enqueuePublication(identity, repo, request(identity, CheckRunStatus.QUEUED), "queued"))
            assertEquals(0, server.postCount.get())

            val restarted = OpenCheckRunRegistry(file).also { assertTrue(it.load()) }
            val coordinator = CheckRunLifecycleCoordinator(restarted, configuredClient())
            val dispatcher = dispatcher(restarted, coordinator, server, workerCount = 1, queueCapacity = 1)
            try {
                await(WAIT_SECONDS) { server.postCount.get() == 1 && restarted.publicationIntentCount() == 0 }
                assertEquals(CheckRunCreatePhase.ACTIVE, restarted.entry(identity.promotionId)?.createPhase)
            } finally {
                dispatcher.close()
            }
        }
    }

    @Test
    fun `shutdown preserves a blocked terminal intent for startup recovery`(@TempDir tmp: Path) {
        LocalCheckRunHttpServer().use { server ->
            val file = tmp.resolve("runs.tsv").toFile()
            val identity = identity(451)
            val initial = OpenCheckRunRegistry(file).also { assertTrue(it.load()) }
            val initialCoordinator = CheckRunLifecycleCoordinator(initial, configuredClient())
            assertTrue(initialCoordinator.enqueuePublication(identity, repo, request(identity, CheckRunStatus.COMPLETED), "finished"))
            val blockedAttempts = AtomicInteger()
            val blocked = CheckRunPublicationDispatcher(
                registry = initial,
                metrics = server.metrics,
                process = {
                    blockedAttempts.incrementAndGet()
                    CheckRunPublicationAttempt.BLOCKED
                },
                workerCount = 1,
                queueCapacity = 1,
                pollIntervalMs = 10,
            )
            await(WAIT_SECONDS) { blockedAttempts.get() == 1 }
            blocked.close()
            assertNotNull(initial.entry(identity.promotionId)?.publicationIntent)
            assertEquals(0, server.postCount.get())

            val restarted = OpenCheckRunRegistry(file).also { assertTrue(it.load()) }
            val coordinator = CheckRunLifecycleCoordinator(restarted, configuredClient())
            val dispatcher = dispatcher(
                restarted,
                coordinator,
                server,
                workerCount = 1,
                queueCapacity = 1,
                nowMillis = { System.currentTimeMillis() + 120_000L },
            )
            try {
                await(WAIT_SECONDS) {
                    server.postCount.get() == 1 && restarted.publicationIntentCount() == 0
                }
                assertEquals("success", server.remoteConclusion(identity.headSha))
            } finally {
                dispatcher.close()
            }
        }
    }

    @Test
    fun `accepted but ambiguous POST is recovered after restart without a duplicate run`(@TempDir tmp: Path) {
        LocalCheckRunHttpServer(holdPosts = true, ambiguousFirstPost = true).use { server ->
            val file = tmp.resolve("runs.tsv").toFile()
            val initial = OpenCheckRunRegistry(file).also { assertTrue(it.load()) }
            val firstCoordinator = CheckRunLifecycleCoordinator(initial, configuredClient())
            val identity = identity(501)
            assertTrue(firstCoordinator.enqueuePublication(identity, repo, request(identity, CheckRunStatus.QUEUED), "queued"))
            val firstDispatcher = dispatcher(initial, firstCoordinator, server, workerCount = 1, queueCapacity = 1)
            try {
                assertTrue(server.postsEntered.await(WAIT_SECONDS, TimeUnit.SECONDS))
                assertTrue(firstCoordinator.enqueuePublication(identity, repo, request(identity, CheckRunStatus.COMPLETED), "finished"))
                server.releasePosts()
                await(WAIT_SECONDS) {
                    val entry = initial.entry(identity.promotionId)
                    entry?.createPhase == CheckRunCreatePhase.UNCERTAIN && entry.publicationIntent?.request?.status == CheckRunStatus.COMPLETED
                }
            } finally {
                server.releasePosts()
                firstDispatcher.close()
            }

            val restarted = OpenCheckRunRegistry(file).also { assertTrue(it.load()) }
            val coordinator = CheckRunLifecycleCoordinator(restarted, configuredClient())
            val advancedClock = AtomicLong(System.currentTimeMillis() + 120_000L)
            val dispatcher = dispatcher(restarted, coordinator, server, workerCount = 1, queueCapacity = 1, nowMillis = advancedClock::get)
            try {
                await(WAIT_SECONDS) {
                    val entry = restarted.entry(identity.promotionId)
                    entry?.createPhase == CheckRunCreatePhase.COMPLETED && entry.publicationIntent == null
                }
                assertEquals(1, server.postCount.get(), "uncertain creates are looked up, never posted again")
                assertEquals(1, server.patchCount.get(), "the retained terminal intent is applied to the recovered run")
                assertEquals(CheckRunStatus.COMPLETED, server.remoteStatus(identity.headSha))
            } finally {
                dispatcher.close()
            }
        }
    }

    @Test
    fun `dry run allowlist and worker token failures defer the same durable intent`(@TempDir tmp: Path) {
        LocalCheckRunHttpServer().use { server ->
            val registry = OpenCheckRunRegistry(tmp.resolve("runs.tsv").toFile()).also { assertTrue(it.load()) }
            val coordinator = CheckRunLifecycleCoordinator(registry, configuredClient())
            val identity = identity(601)
            assertTrue(coordinator.enqueuePublication(identity, repo, request(identity, CheckRunStatus.QUEUED), "queued"))
            val clock = AtomicLong(System.currentTimeMillis())
            val dryRun = java.util.concurrent.atomic.AtomicBoolean(true)
            val allowed = java.util.concurrent.atomic.AtomicBoolean(false)
            val tokenAvailable = java.util.concurrent.atomic.AtomicBoolean(false)
            val blockTokenOnce = java.util.concurrent.atomic.AtomicBoolean(true)
            val tokenResolutionEntered = CountDownLatch(1)
            val allowTokenResolution = CountDownLatch(1)
            val workerCalls = AtomicInteger()
            val tokenWorker = java.util.concurrent.atomic.AtomicReference<String>()
            val metrics = BridgeMetrics()
            val dispatcher = CheckRunPublicationDispatcher(
                registry = registry,
                metrics = metrics,
                workerCount = 1,
                queueCapacity = 1,
                pollIntervalMs = 10,
                nowMillis = clock::get,
                process = { entry ->
                    workerCalls.incrementAndGet()
                    if (!checkRunPublicationEligible(
                            kind = entry.publicationKind,
                            identity = identity,
                            repoSlug = identity.repoSlug,
                            checkName = identity.checkName,
                            publishChecks = true,
                            standaloneSkipEnabled = true,
                            repoAllowed = allowed.get(),
                            dryRun = dryRun.get(),
                        )
                    ) {
                        CheckRunPublicationAttempt.BLOCKED
                    } else {
                        tokenWorker.set(Thread.currentThread().name)
                        if (blockTokenOnce.compareAndSet(true, false)) {
                            tokenResolutionEntered.countDown()
                            check(allowTokenResolution.await(WAIT_SECONDS, TimeUnit.SECONDS))
                        }
                        if (!tokenAvailable.get()) CheckRunPublicationAttempt.RETRYABLE_FAILURE
                        else coordinator.processPublication(identity, "worker-token", repo, server.apiBase)
                    }
                },
            )
            try {
                await(WAIT_SECONDS) { workerCalls.get() >= 1 }
                assertEquals(0, server.postCount.get())
                assertNotNull(registry.entry(identity.promotionId)?.publicationIntent)

                allowed.set(true)
                dryRun.set(false)
                clock.addAndGet(120_000L)
                await(WAIT_SECONDS) { workerCalls.get() >= 2 }
                assertTrue(tokenResolutionEntered.await(WAIT_SECONDS, TimeUnit.SECONDS))
                assertTrue(tokenWorker.get()?.startsWith("teamcity-github-check-run-") == true, "credentials are resolved on a publication worker")
                val callbackPool = Executors.newSingleThreadExecutor()
                try {
                    val callback = callbackPool.submit<Boolean> {
                        coordinator.enqueuePublication(identity, repo, request(identity, CheckRunStatus.IN_PROGRESS), "started")
                    }
                    assertTrue(callback.get(1, TimeUnit.SECONDS), "lifecycle callbacks must not wait on token acquisition")
                } finally {
                    callbackPool.shutdownNow()
                    allowTokenResolution.countDown()
                }
                assertEquals(0, server.postCount.get())

                tokenAvailable.set(true)
                clock.addAndGet(120_000L)
                await(WAIT_SECONDS) { registry.publicationIntentCount() == 0 }
                assertEquals(1, server.postCount.get())
                val prometheus = metrics.renderPrometheus()
                assertTrue(prometheus.contains("bridge_check_run_publication_retries_total"))
            } finally {
                allowTokenResolution.countDown()
                dispatcher.close()
            }
        }
    }

    @Test
    fun `a permanently rejected promotion stops dispatch and stays closed across restart`(@TempDir tmp: Path) {
        LocalCheckRunHttpServer(firstPostRejectionStatus = 422).use { server ->
            val file = tmp.resolve("runs.tsv").toFile()
            val clock = AtomicLong(1000L)
            val registry = OpenCheckRunRegistry(file, now = clock::get).also { assertTrue(it.load()) }
            val coordinator = CheckRunLifecycleCoordinator(registry, configuredClient())
            val identity = identity(651)
            assertTrue(coordinator.enqueuePublication(identity, repo, request(identity, CheckRunStatus.QUEUED), "queued"))
            dispatcher(registry, coordinator, server, workerCount = 1, queueCapacity = 1, nowMillis = clock::get).use {
                await(WAIT_SECONDS) {
                    val current = registry.entry(identity.promotionId)
                    current?.createPhase == CheckRunCreatePhase.REJECTED && current.publicationIntent == null
                }
            }

            assertEquals(1, server.listCount.get())
            assertEquals(1, server.postCount.get())
            assertEquals(1L, server.metrics.snapshot()[BridgeMetrics.CHECK_RUN_PUBLICATION_FAILURES])
            assertEquals(0L, server.metrics.snapshot()[BridgeMetrics.CHECK_RUN_PUBLICATION_RETRIES] ?: 0L)
            clock.addAndGet(120_000L)
            val restarted = OpenCheckRunRegistry(file, now = clock::get).also { assertTrue(it.load()) }
            assertEquals(CheckRunCreatePhase.REJECTED, restarted.entry(identity.promotionId)?.createPhase)
            assertEquals(0, restarted.publicationIntentCount())
            assertTrue(restarted.pendingPublicationEntries(clock.get(), emptySet(), 1).isEmpty())
            assertTrue(restarted.promotionOpenEntries().isEmpty())

            // A later lifecycle event still gets an exact lookup, not a second create.
            val next = CheckRunLifecycleCoordinator(restarted, configuredClient())
            assertTrue(next.enqueuePublication(identity, repo, request(identity, CheckRunStatus.COMPLETED), "finished"))
            assertEquals(
                CheckRunPublicationAttempt.PERMANENT_REJECTION,
                next.processPublication(identity, "test-token", repo, server.apiBase),
            )
            assertEquals(2, server.listCount.get())
            assertEquals(1, server.postCount.get())
            assertEquals(0, restarted.publicationIntentCount())
        }
    }

    @Test
    fun `a permanent rejection cannot acknowledge a newer lifecycle generation`(@TempDir tmp: Path) {
        LocalCheckRunHttpServer(holdPosts = true, firstPostRejectionStatus = 422).use { server ->
            val registry = OpenCheckRunRegistry(tmp.resolve("runs.tsv").toFile()).also { assertTrue(it.load()) }
            val coordinator = CheckRunLifecycleCoordinator(registry, configuredClient())
            val identity = identity(652)
            assertTrue(coordinator.enqueuePublication(identity, repo, request(identity, CheckRunStatus.QUEUED), "queued"))
            dispatcher(registry, coordinator, server, workerCount = 1, queueCapacity = 1).use {
                try {
                    assertTrue(server.postsEntered.await(WAIT_SECONDS, TimeUnit.SECONDS))
                    assertTrue(coordinator.enqueuePublication(identity, repo, request(identity, CheckRunStatus.COMPLETED), "finished"))
                    assertEquals(2L, registry.entry(identity.promotionId)?.publicationIntent?.generation)
                } finally {
                    server.releasePosts()
                }
                await(WAIT_SECONDS) { registry.publicationIntentCount() == 0 }
            }
            assertEquals(2, server.listCount.get(), "the newer intent must still get its own exact lookup")
            assertEquals(1, server.postCount.get())
            assertEquals(CheckRunCreatePhase.REJECTED, registry.entry(identity.promotionId)?.createPhase)
            assertEquals(CheckRunStatus.COMPLETED, registry.entry(identity.promotionId)?.desiredStatus)
            assertEquals(1L, server.metrics.snapshot()[BridgeMetrics.CHECK_RUN_PUBLICATION_FAILURES])
        }
    }

    @Test
    fun `retryable worker failures increment failure and retry metrics while retaining intent`(@TempDir tmp: Path) {
        val registry = OpenCheckRunRegistry(tmp.resolve("runs.tsv").toFile()).also { assertTrue(it.load()) }
        val coordinator = CheckRunLifecycleCoordinator(registry, configuredClient())
        val identity = identity(650)
        assertTrue(coordinator.enqueuePublication(identity, repo, request(identity, CheckRunStatus.QUEUED), "queued"))

        val clock = AtomicLong(System.currentTimeMillis())
        val attempts = AtomicInteger()
        val metrics = BridgeMetrics()
        val dispatcher = CheckRunPublicationDispatcher(
            registry = registry,
            metrics = metrics,
            workerCount = 1,
            queueCapacity = 1,
            pollIntervalMs = 10,
            nowMillis = clock::get,
            process = {
                attempts.incrementAndGet()
                CheckRunPublicationAttempt.RETRYABLE_FAILURE
            },
        )
        try {
            await(WAIT_SECONDS) {
                metrics.snapshot()[BridgeMetrics.CHECK_RUN_PUBLICATION_FAILURES] == 1L
            }
            clock.addAndGet(120_000L)
            await(WAIT_SECONDS) {
                attempts.get() >= 2 &&
                    metrics.snapshot()[BridgeMetrics.CHECK_RUN_PUBLICATION_RETRIES] == 1L &&
                    metrics.snapshot()[BridgeMetrics.CHECK_RUN_PUBLICATION_FAILURES] == 2L
            }
            assertEquals(2L, metrics.snapshot()[BridgeMetrics.CHECK_RUN_PUBLICATION_FAILURES])
            assertNotNull(registry.entry(identity.promotionId)?.publicationIntent)
        } finally {
            dispatcher.close()
        }
    }

    @Test
    fun `publication gate rejects stale identity and disabled paths`() {
        val identity = identity(701)
        val kind = CheckRunPublicationKind.STANDALONE_SKIP
        fun eligible(
            repoSlug: String = identity.repoSlug,
            checkName: String = identity.checkName,
            publishChecks: Boolean = true,
            skipEnabled: Boolean = true,
            repoAllowed: Boolean = true,
            dryRun: Boolean = false,
        ) = checkRunPublicationEligible(
            kind, identity, repoSlug, checkName, publishChecks, skipEnabled, repoAllowed, dryRun,
        )

        assertTrue(eligible())
        assertFalse(eligible(repoSlug = "owner/other"))
        assertFalse(eligible(checkName = "renamed"))
        assertFalse(eligible(publishChecks = false))
        assertFalse(eligible(skipEnabled = false))
        assertFalse(eligible(repoAllowed = false))
        assertFalse(eligible(dryRun = true))
    }

    @Test
    fun `standalone ambiguous POST keeps its dedup key across restart without a duplicate run`(@TempDir tmp: Path) {
        LocalCheckRunHttpServer(ambiguousFirstPost = true).use { server ->
            val file = tmp.resolve("runs.tsv").toFile()
            val clock = AtomicLong(1_000L)
            val registry = OpenCheckRunRegistry(
                file,
                now = clock::get,
                terminalRetentionMs = 100L,
                maxTerminalEntries = 1,
            ).also { assertTrue(it.load()) }
            val identity = identity(801)
            val kind = CheckRunPublicationKind.STANDALONE_SKIP
            val request = request(identity, CheckRunStatus.COMPLETED).copy(conclusion = CheckRunConclusion.SKIPPED)
            val deduplicator = StandaloneCheckRunDeduplicator(registry)
            assertTrue(deduplicator.enqueueOnce(identity, kind, request, "webhook/skipped/test"))

            val metrics = BridgeMetrics()
            val processor = StandaloneCheckRunPublicationProcessor(registry, configuredClient(), metrics)
            val dispatcher = CheckRunPublicationDispatcher(
                registry = registry,
                metrics = metrics,
                process = { entry ->
                    processor.process(entry, entryIdentity(entry), repo, "test-token", server.apiBase)
                },
                workerCount = 1,
                queueCapacity = 1,
                pollIntervalMs = 10,
            )
            try {
                await(WAIT_SECONDS) {
                    server.postCount.get() == 1 && registry.publicationIntentCount() == 0
                }
                val durable = registry.entry(StandaloneCheckRunDeduplicator(registry).syntheticPromotionId(identity, kind))
                assertEquals(CheckRunCreatePhase.UNCERTAIN, durable?.createPhase)
                assertNull(durable?.publicationIntent)
                assertEquals("skipped", server.remoteConclusion(identity.headSha))
                assertEquals(1, server.remoteRunCount())
                assertFalse(
                    deduplicator.enqueueOnce(
                        identity, CheckRunPublicationKind.STANDALONE_REUSE,
                        request(identity, CheckRunStatus.COMPLETED), "webhook/reused-success",
                    ),
                )
                assertFalse(deduplicator.enqueueOnce(identity, kind, request, "webhook/skipped/redelivery"))
            } finally {
                dispatcher.close()
            }

            val key = deduplicator.syntheticPromotionId(identity, kind)
            fun saveOrdinaryTerminal(promotionId: Long, openedAt: Long) {
                assertTrue(registry.save(
                    OpenCheckRunRegistry.Entry(
                        promotionId = promotionId,
                        buildTypeExternalId = "Ordinary_$promotionId",
                        repoSlug = repo.slug,
                        checkName = "Ordinary $promotionId",
                        headSha = "ordinary-$promotionId",
                        externalId = "ordinary-$promotionId",
                        checkRunId = promotionId,
                        desiredStatus = CheckRunStatus.COMPLETED,
                        confirmedStatus = CheckRunStatus.COMPLETED,
                        openedAt = openedAt,
                        createPhase = CheckRunCreatePhase.COMPLETED,
                    ),
                ))
                assertTrue(registry.flush())
            }
            clock.set(1_050L)
            saveOrdinaryTerminal(9_801L, clock.get())
            clock.set(1_060L)
            saveOrdinaryTerminal(9_802L, clock.get())
            assertNotNull(registry.entry(key), "ordinary terminal-row pressure must preserve the uncertain dedup tombstone")
            assertEquals(2, registry.snapshot().size, "one capped ordinary terminal plus the protected tombstone remain")

            // Simulate enough elapsed time for ordinary terminal entries to expire on startup.
            clock.set(5_000L)
            val restarted = OpenCheckRunRegistry(
                file,
                now = clock::get,
                terminalRetentionMs = 100L,
                maxTerminalEntries = 1,
            ).also { assertTrue(it.load()) }
            assertEquals(listOf(key), restarted.snapshot().map { it.promotionId })
            val restartedDeduplicator = StandaloneCheckRunDeduplicator(restarted)
            assertFalse(restartedDeduplicator.enqueueOnce(identity, kind, request, "webhook/skipped/restart-redelivery"))
            assertFalse(
                restartedDeduplicator.enqueueOnce(
                    identity, CheckRunPublicationKind.STANDALONE_REUSE,
                    request(identity, CheckRunStatus.COMPLETED), "webhook/reused-success",
                ),
            )
            assertEquals(1, server.postCount.get())
            assertEquals(1, server.remoteRunCount())
        }
    }

    @Test
    fun `standalone explicit rate limit retries through the dispatcher and keeps the shared key`(@TempDir tmp: Path) {
        LocalCheckRunHttpServer(expectedPosts = 2, firstPostRejectionStatus = 429).use { server ->
            val registry = OpenCheckRunRegistry(tmp.resolve("runs.tsv").toFile()).also { assertTrue(it.load()) }
            val identity = identity(802)
            val kind = CheckRunPublicationKind.STANDALONE_SKIP
            val request = request(identity, CheckRunStatus.COMPLETED).copy(conclusion = CheckRunConclusion.SKIPPED)
            val deduplicator = StandaloneCheckRunDeduplicator(registry)
            assertTrue(deduplicator.enqueueOnce(identity, kind, request, "webhook/skipped/test"))

            val key = deduplicator.syntheticPromotionId(identity, kind)
            val metrics = BridgeMetrics()
            val processor = StandaloneCheckRunPublicationProcessor(registry, configuredClient(), metrics)
            val clock = AtomicLong(System.currentTimeMillis())
            val dispatcher = CheckRunPublicationDispatcher(
                registry = registry,
                metrics = metrics,
                process = { entry ->
                    processor.process(entry, entryIdentity(entry), repo, "test-token", server.apiBase)
                },
                workerCount = 1,
                queueCapacity = 1,
                pollIntervalMs = 10,
                nowMillis = clock::get,
            )
            try {
                await(WAIT_SECONDS) {
                    server.postCount.get() == 1 &&
                        registry.entry(key)?.createPhase == CheckRunCreatePhase.RETRYABLE &&
                        (metrics.snapshot()[BridgeMetrics.CHECK_RUN_PUBLICATION_FAILURES] ?: 0L) == 1L
                }
                assertFalse(
                    deduplicator.enqueueOnce(
                        identity, CheckRunPublicationKind.STANDALONE_REUSE,
                        request(identity, CheckRunStatus.COMPLETED), "webhook/reused-success",
                    ),
                )
                clock.addAndGet(120_000L)
                await(WAIT_SECONDS) {
                    server.postCount.get() == 2 && registry.publicationIntentCount() == 0
                }
                assertEquals(CheckRunCreatePhase.COMPLETED, registry.entry(key)?.createPhase)
                assertEquals(1, server.remoteRunCount())
                assertEquals("skipped", server.remoteConclusion(identity.headSha))
                assertTrue((metrics.snapshot()[BridgeMetrics.CHECK_RUN_PUBLICATION_RETRIES] ?: 0L) >= 1L)
            } finally {
                dispatcher.close()
            }
        }
    }

    @Test
    fun `standalone permanent rejection releases the durable key after one POST`(@TempDir tmp: Path) {
        LocalCheckRunHttpServer(firstPostRejectionStatus = 422).use { server ->
            val registry = OpenCheckRunRegistry(tmp.resolve("runs.tsv").toFile()).also { assertTrue(it.load()) }
            val identity = identity(803)
            val deduplicator = StandaloneCheckRunDeduplicator(registry)
            val skipped = request(identity, CheckRunStatus.COMPLETED).copy(conclusion = CheckRunConclusion.SKIPPED)
            assertTrue(deduplicator.enqueueOnce(identity, CheckRunPublicationKind.STANDALONE_SKIP, skipped, "webhook/skipped/test"))

            val metrics = BridgeMetrics()
            val processor = StandaloneCheckRunPublicationProcessor(registry, configuredClient(), metrics)
            val dispatcher = CheckRunPublicationDispatcher(
                registry = registry,
                metrics = metrics,
                process = { entry ->
                    processor.process(entry, entryIdentity(entry), repo, "test-token", server.apiBase)
                },
                workerCount = 1,
                queueCapacity = 1,
                pollIntervalMs = 10,
            )
            try {
                await(WAIT_SECONDS) {
                    server.postCount.get() == 1 && registry.publicationIntentCount() == 0
                }
                assertEquals(0, server.remoteRunCount())
                assertEquals(0, registry.size())
                dispatcher.close()
                assertTrue(
                    deduplicator.enqueueOnce(
                        identity, CheckRunPublicationKind.STANDALONE_REUSE,
                        request(identity, CheckRunStatus.COMPLETED), "webhook/reused-success",
                    ),
                )
            } finally {
                dispatcher.close()
            }
        }
    }

    private fun dispatcher(
        registry: OpenCheckRunRegistry,
        coordinator: CheckRunLifecycleCoordinator,
        server: LocalCheckRunHttpServer,
        workerCount: Int,
        queueCapacity: Int,
        nowMillis: () -> Long = System::currentTimeMillis,
    ) = CheckRunPublicationDispatcher(
        registry = registry,
        metrics = server.metrics,
        process = { entry ->
            val identity = entryIdentity(entry)
            coordinator.processPublication(identity, "test-token", repo, server.apiBase)
        },
        workerCount = workerCount,
        queueCapacity = queueCapacity,
        pollIntervalMs = 10,
        nowMillis = nowMillis,
    )

    private fun configuredClient() = GitHubClient().apply {
        maxAttempts = 1
        baseDelayMs = 0
        sleeper = {}
    }

    private fun identity(id: Long) = CheckRunIdentity(
        promotionId = id,
        buildTypeExternalId = "BuildType_$id",
        repoSlug = repo.slug,
        checkName = "Build $id",
        headSha = "sha-$id",
    )

    private fun request(identity: CheckRunIdentity, status: CheckRunStatus) = CheckRunRequest(
        name = identity.checkName,
        headSha = identity.headSha,
        status = status,
        conclusion = if (status == CheckRunStatus.COMPLETED) CheckRunConclusion.SUCCESS else null,
        outputTitle = when (status) {
            CheckRunStatus.QUEUED -> "Queued"
            CheckRunStatus.IN_PROGRESS -> "Building"
            CheckRunStatus.COMPLETED -> "Passed"
        },
        outputSummary = "Check Run lifecycle test",
    )

    private fun entryIdentity(entry: OpenCheckRunRegistry.Entry) = CheckRunIdentity(
        promotionId = entry.promotionId,
        buildTypeExternalId = entry.buildTypeExternalId,
        repoSlug = entry.repoSlug!!,
        checkName = entry.checkName!!,
        headSha = entry.headSha,
    )

    private fun await(seconds: Long, condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds)
        while (System.nanoTime() < deadline) {
            if (condition()) return
            Thread.sleep(10)
        }
        assertTrue(condition(), "condition did not become true within $seconds seconds")
    }

    private class LocalCheckRunHttpServer(
        holdPosts: Boolean = false,
        expectedPosts: Int = 1,
        private val ambiguousFirstPost: Boolean = false,
        private val firstPostRejectionStatus: Int? = null,
        holdPatches: Boolean = false,
        private val ambiguousPatchNumbers: Set<Int> = emptySet(),
    ) : AutoCloseable {
        private val mapper = ObjectMapper()
        private val httpExecutor = Executors.newCachedThreadPool()
        private val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        private val remoteRuns = java.util.concurrent.ConcurrentHashMap<Long, RemoteRun>()
        private val nextId = AtomicLong(700)
        private val activePosts = AtomicInteger()
        private val closed = java.util.concurrent.atomic.AtomicBoolean()
        val postsEntered = CountDownLatch(expectedPosts)
        private val allowPostResponses = CountDownLatch(if (holdPosts) 1 else 0)
        val patchEntered = CountDownLatch(1)
        private val allowPatchResponses = CountDownLatch(if (holdPatches) 1 else 0)
        val listCount = AtomicInteger()
        val postCount = AtomicInteger()
        val patchCount = AtomicInteger()
        val maxConcurrentPosts = AtomicInteger()
        val metrics = BridgeMetrics()
        val apiBase: String get() = "http://127.0.0.1:${server.address.port}"

        init {
            server.executor = httpExecutor
            server.createContext("/repos/") { exchange -> handle(exchange) }
            server.start()
        }

        fun releasePosts() {
            allowPostResponses.countDown()
        }

        fun releasePatches() {
            allowPatchResponses.countDown()
        }

        fun remoteStatus(headSha: String): CheckRunStatus? = remoteRuns.values.firstOrNull { it.headSha == headSha }?.status
        fun remoteConclusion(headSha: String): String? = remoteRuns.values.firstOrNull { it.headSha == headSha }?.conclusion
        fun remoteRunCount(): Int = remoteRuns.size

        private fun handle(exchange: HttpExchange) {
            try {
                when {
                    exchange.requestMethod == "GET" && exchange.requestURI.path.contains("/commits/") -> listRuns(exchange)
                    exchange.requestMethod == "GET" && exchange.requestURI.path.contains("/check-runs/") -> getRun(exchange)
                    exchange.requestMethod == "POST" -> createRun(exchange)
                    exchange.requestMethod == "PATCH" -> updateRun(exchange)
                    else -> respond(exchange, 404, "{}")
                }
            } catch (e: Exception) {
                exchange.close()
                if (!closed.get()) throw e
            }
        }

        private fun createRun(exchange: HttpExchange) {
            val payload = mapper.readTree(exchange.requestBody.readBytes())
            val postNumber = postCount.incrementAndGet()
            val active = activePosts.incrementAndGet()
            maxConcurrentPosts.updateAndGet { maxOf(it, active) }
            postsEntered.countDown()
            try {
                check(allowPostResponses.await(WAIT_SECONDS, TimeUnit.SECONDS)) { "controlled POST response was not released" }
                if (postNumber == 1 && firstPostRejectionStatus != null) {
                    respond(exchange, firstPostRejectionStatus, """{"message":"controlled explicit rejection"}""")
                    return
                }
                val id = nextId.incrementAndGet()
                val run = RemoteRun(
                    id = id,
                    externalId = payload.path("external_id").asText(null),
                    name = payload.path("name").asText(),
                    headSha = payload.path("head_sha").asText(),
                    status = CheckRunStatus.entries.first { it.apiValue == payload.path("status").asText() },
                )
                if (run.status == CheckRunStatus.COMPLETED) run.conclusion = payload.path("conclusion").asText(null)
                remoteRuns[id] = run
                if (ambiguousFirstPost && postNumber == 1) {
                    respond(exchange, 500, """{"message":"create may have been accepted"}""")
                    return
                }
                respond(exchange, 201, """{"id":$id}""")
            } finally {
                activePosts.decrementAndGet()
            }
        }

        private fun listRuns(exchange: HttpExchange) {
            listCount.incrementAndGet()
            val headSha = exchange.requestURI.path.substringAfter("/commits/").substringBefore("/check-runs")
            val runs = remoteRuns.values.filter { it.headSha == headSha }
            val payload = mapper.createObjectNode().put("total_count", runs.size)
            val array = payload.putArray("check_runs")
            runs.forEach { run -> array.add(runNode(run)) }
            respond(exchange, 200, mapper.writeValueAsString(payload))
        }

        private fun getRun(exchange: HttpExchange) {
            val id = exchange.requestURI.path.substringAfterLast('/').toLongOrNull()
            val run = id?.let(remoteRuns::get)
            if (run == null) respond(exchange, 404, "{}")
            else respond(exchange, 200, mapper.writeValueAsString(runNode(run)))
        }

        private fun updateRun(exchange: HttpExchange) {
            val id = exchange.requestURI.path.substringAfterLast('/').toLongOrNull()
            val run = id?.let(remoteRuns::get)
            val payload = mapper.readTree(exchange.requestBody.readBytes())
            if (run == null) {
                respond(exchange, 404, "{}")
                return
            }
            patchEntered.countDown()
            check(allowPatchResponses.await(WAIT_SECONDS, TimeUnit.SECONDS)) { "controlled PATCH response was not released" }
            run.status = CheckRunStatus.entries.first { it.apiValue == payload.path("status").asText() }
            run.conclusion = payload.path("conclusion").asText(null)
            if (patchCount.incrementAndGet() in ambiguousPatchNumbers) {
                respond(exchange, 500, """{"message":"update may have been accepted"}""")
            } else respond(exchange, 200, """{"id":${run.id}}""")
        }

        private fun runNode(run: RemoteRun): JsonNode = mapper.createObjectNode()
            .put("id", run.id)
            .put("external_id", run.externalId)
            .put("name", run.name)
            .put("head_sha", run.headSha)
            .put("status", run.status.apiValue)
            .put("conclusion", run.conclusion)

        private fun respond(exchange: HttpExchange, status: Int, body: String) {
            val bytes = body.toByteArray(Charsets.UTF_8)
            exchange.responseHeaders.add("Content-Type", "application/json")
            exchange.sendResponseHeaders(status, bytes.size.toLong())
            exchange.responseBody.use { it.write(bytes) }
        }

        override fun close() {
            closed.set(true)
            releasePosts()
            releasePatches()
            server.stop(0)
            httpExecutor.shutdownNow()
        }

        private data class RemoteRun(
            val id: Long,
            val externalId: String?,
            val name: String,
            val headSha: String,
            @Volatile var status: CheckRunStatus,
            @Volatile var conclusion: String? = null,
        )
    }

    companion object {
        private const val WAIT_SECONDS = 5L
    }
}
