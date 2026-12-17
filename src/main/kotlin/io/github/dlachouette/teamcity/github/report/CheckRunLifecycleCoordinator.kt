package io.github.dlachouette.teamcity.github.report

import com.intellij.openapi.diagnostic.Logger
import io.github.dlachouette.teamcity.github.api.CheckRunCreateResult
import io.github.dlachouette.teamcity.github.api.CheckRunConclusion
import io.github.dlachouette.teamcity.github.api.CheckRunLookup
import io.github.dlachouette.teamcity.github.api.CheckRunRequest
import io.github.dlachouette.teamcity.github.api.CheckRunStatus
import io.github.dlachouette.teamcity.github.api.CheckRunSummary
import io.github.dlachouette.teamcity.github.api.CheckRunUpdateResult
import io.github.dlachouette.teamcity.github.api.GitHubClient
import io.github.dlachouette.teamcity.github.api.RepoCoords
import java.security.MessageDigest

data class CheckRunIdentity(
    val promotionId: Long,
    val buildTypeExternalId: String,
    val repoSlug: String,
    val checkName: String,
    val headSha: String,
) {
    fun matches(entry: OpenCheckRunRegistry.Entry): Boolean =
        entry.promotionId == promotionId &&
            entry.buildTypeExternalId == buildTypeExternalId &&
            entry.repoSlug == repoSlug &&
            entry.checkName == checkName &&
            entry.headSha == headSha

    fun sameCheckDefinition(other: CheckRunIdentity): Boolean =
        buildTypeExternalId == other.buildTypeExternalId &&
            repoSlug == other.repoSlug &&
            checkName == other.checkName &&
            headSha == other.headSha

}

/** Serializes callbacks per promotion and owns the create-once / update-by-id lifecycle. */
class CheckRunLifecycleCoordinator(
    private val registry: OpenCheckRunRegistry,
    private val gitHubClient: GitHubClient,
) {

    private val workerLocks = Array(64) { Any() }

    private data class PreparedWrite(val entry: OpenCheckRunRegistry.Entry, val request: CheckRunRequest)

    private sealed interface AbandonPreparation {
        data class Finished(val result: Boolean) : AbandonPreparation
        data class PublishTerminal(
            val identity: CheckRunIdentity,
            val accessToken: String,
            val repo: RepoCoords,
            val apiBase: String,
            val request: CheckRunRequest,
        ) : AbandonPreparation
    }

    fun publish(
        identity: CheckRunIdentity,
        accessToken: String,
        repo: RepoCoords,
        request: CheckRunRequest,
        apiBase: String,
        label: String,
    ): Boolean {
        if (!enqueuePublication(identity, repo, request, label)) return false
        return processPublication(identity, accessToken, repo, apiBase) == CheckRunPublicationAttempt.ACKNOWLEDGED
    }

    /** Persist the latest lifecycle request without resolving credentials or doing HTTP. */
    fun enqueuePublication(
        identity: CheckRunIdentity,
        repo: RepoCoords,
        request: CheckRunRequest,
        label: String,
        backfillOnly: Boolean = false,
        origin: CheckRunPublicationOrigin = CheckRunPublicationOrigin.LIFECYCLE,
    ): Boolean = registry.withPromotionLock(identity.promotionId) {
        if (!checkUsable(identity, repo)) return@withPromotionLock false
        if (request.name != identity.checkName || request.headSha != identity.headSha) {
            LOG.warn("Refusing $label Check Run for promotion ${identity.promotionId}: request identity does not match its registry identity")
            return@withPromotionLock false
        }
        val existing = registry.entry(identity.promotionId)
        if (existing != null && existing.createPhase == CheckRunCreatePhase.LEGACY) {
            warnLegacy(existing)
            return@withPromotionLock false
        }
        if (existing != null && !identity.matches(existing)) {
            warnMismatch(identity)
            return@withPromotionLock false
        }
        if (existing?.policyOutcome != null) {
            LOG.debug("Ignoring non-authoritative Check Run callback for promotion ${identity.promotionId} while a policy outcome owns it")
            return@withPromotionLock false
        }
        if (origin != CheckRunPublicationOrigin.LIFECYCLE &&
            (request.status != CheckRunStatus.COMPLETED || request.conclusion == null)
        ) return@withPromotionLock false
        if (origin == CheckRunPublicationOrigin.QUEUE_CANCELLATION &&
            request.conclusion != CheckRunConclusion.CANCELLED
        ) return@withPromotionLock false

        val pending = existing?.publicationIntent
        val inferredWrite = pending?.inferredWrite.takeIf { origin == CheckRunPublicationOrigin.QUEUE_CANCELLATION }
        // Only a direct queue cancellation may correct a still-pending inferred
        // terminal write. A completed real/policy result remains immutable.
        if (existing?.createPhase == CheckRunCreatePhase.COMPLETED && inferredWrite == null) return@withPromotionLock true
        if (existing?.createPhase == CheckRunCreatePhase.ABANDONED) return@withPromotionLock false

        // A sweep may have read the queue before the cancellation callback.
        // Check the durable payload under the promotion lock, not the snapshot
        // or desiredStatus (also COMPLETED for a deferred, unknown outcome).
        if ((backfillOnly || origin == CheckRunPublicationOrigin.FALLBACK) &&
            pending?.request?.status == CheckRunStatus.COMPLETED
        ) {
            return@withPromotionLock true
        }
        val desired = maxStatus(existing?.desiredStatus, request.status)
        if (existing?.desiredStatus != null && rank(request.status) < rank(existing.desiredStatus)) {
            return@withPromotionLock true
        }
        val externalId = existing?.externalId ?: externalIdFor(identity) ?: run {
            warnRegistryUnavailable()
            return@withPromotionLock false
        }
        val generation = (pending?.generation ?: 0L) + 1L
        val now = registry.nowMillis()
        val intent = DurableCheckRunPublicationIntent(
            action = CheckRunPublicationAction.PUBLISH,
            request = request.copy(annotations = request.annotations.toList()),
            label = label,
            generation = generation,
            queuedAtMillis = now,
            nextAttemptAtMillis = now,
            origin = origin,
            inferredWrite = inferredWrite,
        )
        val entry = (existing ?: OpenCheckRunRegistry.Entry(
            promotionId = identity.promotionId,
            buildTypeExternalId = identity.buildTypeExternalId,
            headSha = identity.headSha,
            openedAt = now,
            repoSlug = identity.repoSlug,
            checkName = identity.checkName,
            externalId = externalId,
            desiredStatus = desired,
            createPhase = CheckRunCreatePhase.RESERVED,
        )).copy(
            externalId = externalId,
            desiredStatus = desired,
            publicationKind = CheckRunPublicationKind.PROMOTION,
            publicationIntent = intent,
        )
        persist(entry)
    }

    /** The worker-only path. It holds a worker stripe, never the callback promotion lock, during HTTP. */
    fun processPublication(
        identity: CheckRunIdentity,
        accessToken: String,
        repo: RepoCoords,
        apiBase: String,
    ): CheckRunPublicationAttempt = synchronized(workerLocks[lockIndex(identity.promotionId)]) {
        if (!checkUsable(identity, repo)) return@synchronized CheckRunPublicationAttempt.BLOCKED
        var entry = registry.entry(identity.promotionId) ?: return@synchronized CheckRunPublicationAttempt.BLOCKED
        if (!identity.matches(entry) || entry.publicationKind != CheckRunPublicationKind.PROMOTION) {
            warnMismatch(identity)
            return@synchronized CheckRunPublicationAttempt.BLOCKED
        }
        if (entry.createPhase == CheckRunCreatePhase.POSTING) {
            if (!persistWorker(entry.copy(createPhase = CheckRunCreatePhase.UNCERTAIN), identity)) {
                return@synchronized CheckRunPublicationAttempt.RETRYABLE_FAILURE
            }
            entry = registry.entry(identity.promotionId) ?: return@synchronized CheckRunPublicationAttempt.BLOCKED
        }
        var intent = entry.publicationIntent ?: return@synchronized CheckRunPublicationAttempt.ACKNOWLEDGED
        if (intent.action == CheckRunPublicationAction.LOOKUP_ONLY) {
            return@synchronized processRecovery(identity, accessToken, repo, apiBase, intent)
        }
        if (entry.createPhase == CheckRunCreatePhase.POLICY_PENDING ||
            entry.policyOutcome?.committed == false
        ) return@synchronized CheckRunPublicationAttempt.BLOCKED
        val policyOutcome = entry.policyOutcome?.takeIf { it.committed }
        if (policyOutcome != null) {
            intent = intent.copy(request = requestFor(policyOutcome, identity))
        }
        val request = intent.request ?: return@synchronized CheckRunPublicationAttempt.BLOCKED
        if (request.name != identity.checkName || request.headSha != identity.headSha) {
            warnMismatch(identity)
            return@synchronized CheckRunPublicationAttempt.BLOCKED
        }
        if (entry.createPhase == CheckRunCreatePhase.LEGACY) {
            warnLegacy(entry)
            return@synchronized CheckRunPublicationAttempt.BLOCKED
        }
        if (entry.createPhase == CheckRunCreatePhase.ABANDONED) return@synchronized CheckRunPublicationAttempt.BLOCKED
        val ok = publishLocked(identity, accessToken, repo, request, apiBase, intent.label, intent.generation, policyOutcome)
        if (ok) {
            acknowledgePublication(identity, intent.generation)
            CheckRunPublicationAttempt.ACKNOWLEDGED
        } else {
            entry = registry.entry(identity.promotionId) ?: return@synchronized CheckRunPublicationAttempt.BLOCKED
            when (entry.createPhase) {
                CheckRunCreatePhase.REJECTED -> finishRejectedPublication(identity, intent)
                CheckRunCreatePhase.LEGACY,
                CheckRunCreatePhase.ABANDONED,
                CheckRunCreatePhase.POLICY_PENDING -> CheckRunPublicationAttempt.BLOCKED
                else -> CheckRunPublicationAttempt.RETRYABLE_FAILURE
            }
        }
    }

    /** Request an exact external-id lookup without authorizing another POST. */
    fun enqueueRecovery(identity: CheckRunIdentity): Boolean = registry.withPromotionLock(identity.promotionId) {
        if (!registry.available) {
            warnRegistryUnavailable()
            return@withPromotionLock false
        }
        val existing = registry.entry(identity.promotionId)
        if (existing != null && (existing.createPhase == CheckRunCreatePhase.LEGACY || !identity.matches(existing))) {
            if (existing.createPhase == CheckRunCreatePhase.LEGACY) warnLegacy(existing) else warnMismatch(identity)
            return@withPromotionLock false
        }
        if (existing?.checkRunId != null || existing?.createPhase == CheckRunCreatePhase.COMPLETED) {
            return@withPromotionLock true
        }
        if (existing?.policyOutcome != null) return@withPromotionLock true
        if (existing?.publicationIntent?.action == CheckRunPublicationAction.PUBLISH) return@withPromotionLock true
        val externalId = existing?.externalId ?: externalIdFor(identity) ?: return@withPromotionLock false
        val now = registry.nowMillis()
        val intent = DurableCheckRunPublicationIntent(
            action = CheckRunPublicationAction.LOOKUP_ONLY,
            request = null,
            label = "recovery/lookup",
            generation = (existing?.publicationIntent?.generation ?: 0L) + 1L,
            queuedAtMillis = now,
            nextAttemptAtMillis = now,
        )
        val entry = (existing ?: OpenCheckRunRegistry.Entry(
            promotionId = identity.promotionId,
            buildTypeExternalId = identity.buildTypeExternalId,
            headSha = identity.headSha,
            openedAt = now,
            repoSlug = identity.repoSlug,
            checkName = identity.checkName,
            externalId = externalId,
            desiredStatus = CheckRunStatus.QUEUED,
            createPhase = CheckRunCreatePhase.RESERVED,
        )).copy(externalId = externalId, publicationIntent = intent)
        persist(entry)
    }

    /** Drop a durable intent when a worker discovers the promotion was personal. */
    fun discardPublication(identity: CheckRunIdentity): Boolean = registry.withPromotionLock(identity.promotionId) {
        val current = registry.entry(identity.promotionId) ?: return@withPromotionLock true
        if (!identity.matches(current)) {
            warnMismatch(identity)
            return@withPromotionLock false
        }
        val phase = when {
            current.checkRunId != null -> current.createPhase
            current.createPhase == CheckRunCreatePhase.POSTING || current.createPhase == CheckRunCreatePhase.UNCERTAIN -> CheckRunCreatePhase.UNCERTAIN
            else -> CheckRunCreatePhase.ABANDONED
        }
        persist(current.copy(createPhase = phase, publicationIntent = null))
    }

    /** Persist the exact policy-approved terminal result before the queue item is removed. */
    fun preparePolicyOutcome(identity: CheckRunIdentity, outcome: CheckRunPolicyOutcome): Boolean =
        registry.withPromotionLock(identity.promotionId) {
            preparePolicyOutcomeLocked(identity, outcome)
        }

    /** Roll a prepared result back when TeamCity could not remove the queue item. */
    fun rollbackPolicyOutcome(identity: CheckRunIdentity): Boolean = registry.withPromotionLock(identity.promotionId) {
        rollbackPolicyOutcomeLocked(identity)
    }

    /** Commit a prepared removal and publish its stored terminal result. */
    fun commitPolicyOutcome(
        identity: CheckRunIdentity,
        accessToken: String?,
        repo: RepoCoords,
        apiBase: String,
        label: String,
    ): Boolean {
        if (!commitPolicyOutcomeDurable(identity, repo, label)) return false
        if (accessToken == null) return false
        return processPublication(identity, accessToken, repo, apiBase) == CheckRunPublicationAttempt.ACKNOWLEDGED
    }

    /** Commit the policy result to disk and make it eligible for the shared worker queue. */
    fun commitPolicyOutcomeDurable(identity: CheckRunIdentity, repo: RepoCoords, label: String): Boolean =
        registry.withPromotionLock(identity.promotionId) {
            commitPolicyOutcomeLocked(identity, repo, label)
        }

    /** Compatibility helper that performs durable local removal before synchronous publication. */
    fun removeWithPolicyOutcome(
        identity: CheckRunIdentity,
        outcome: CheckRunPolicyOutcome,
        accessToken: String?,
        repo: RepoCoords,
        apiBase: String,
        label: String,
        removalVerified: () -> Boolean = { true },
        removeFromQueue: () -> Unit,
    ): Boolean {
        val removed = removeWithPolicyOutcomeDurable(
            identity, outcome, repo, label, removalVerified, removeFromQueue,
        )
        if (!removed || accessToken == null) return removed
        processPublication(identity, accessToken, repo, apiBase)
        return true
    }

    /** Keep the queue mutation synchronous and durable; publication happens after this returns. */
    fun removeWithPolicyOutcomeDurable(
        identity: CheckRunIdentity,
        outcome: CheckRunPolicyOutcome,
        repo: RepoCoords,
        label: String,
        removalVerified: () -> Boolean = { true },
        removeFromQueue: () -> Unit,
    ): Boolean = registry.withPromotionLock(identity.promotionId) {
        if (!preparePolicyOutcomeLocked(identity, outcome)) return@withPromotionLock false
        try {
            removeFromQueue()
        } catch (e: Exception) {
            rollbackPolicyOutcomeLocked(identity)
            throw e
        }
        if (!removalVerified()) {
            rollbackPolicyOutcomeLocked(identity)
            return@withPromotionLock false
        }
        if (!commitPolicyOutcomeLocked(identity, repo, label)) {
            LOG.warn("Queue was removed for promotion ${identity.promotionId}; the saved $label Check Run outcome remains pending reconciliation")
        }
        true
    }

    /** Resolve a create whose POST may have completed before the server stopped. */
    fun recover(
        identity: CheckRunIdentity,
        accessToken: String,
        repo: RepoCoords,
        apiBase: String,
    ): Boolean = synchronized(workerLocks[lockIndex(identity.promotionId)]) {
        if (!checkUsable(identity, repo)) return@synchronized false
        val entry = registry.entry(identity.promotionId) ?: return@synchronized false
        if (entry.createPhase == CheckRunCreatePhase.LEGACY) {
            warnLegacy(entry)
            return@synchronized false
        }
        if (!identity.matches(entry)) {
            warnMismatch(identity)
            return@synchronized false
        }
        if (entry.policyOutcome != null) return@synchronized false
        if (entry.checkRunId != null) return@synchronized true
        val intent = entry.publicationIntent ?: DurableCheckRunPublicationIntent(
            action = CheckRunPublicationAction.LOOKUP_ONLY,
            request = null,
            label = "recovery/lookup",
            generation = 0L,
            queuedAtMillis = registry.nowMillis(),
        )
        processRecovery(identity, accessToken, repo, apiBase, intent) == CheckRunPublicationAttempt.ACKNOWLEDGED
    }

    /** Hold a removed queued promotion until reconciliation has a real outcome. */
    fun deferUntilOutcome(identity: CheckRunIdentity): Boolean = registry.withPromotionLock(identity.promotionId) {
        if (!registry.available) {
            warnRegistryUnavailable()
            return@withPromotionLock false
        }
        val existing = registry.entry(identity.promotionId)
        if (existing == null) {
            val externalId = externalIdFor(identity) ?: run {
                LOG.warn("Cannot defer promotion ${identity.promotionId}: no stable Check Run correlation is available")
                return@withPromotionLock false
            }
            val now = registry.nowMillis()
            val deferred = OpenCheckRunRegistry.Entry(
                promotionId = identity.promotionId,
                buildTypeExternalId = identity.buildTypeExternalId,
                headSha = identity.headSha,
                openedAt = now,
                repoSlug = identity.repoSlug,
                checkName = identity.checkName,
                externalId = externalId,
                desiredStatus = CheckRunStatus.COMPLETED,
                createPhase = CheckRunCreatePhase.RESERVED,
                publicationIntent = DurableCheckRunPublicationIntent(
                    action = CheckRunPublicationAction.LOOKUP_ONLY,
                    request = null,
                    label = "recovery/lookup",
                    generation = 1,
                    queuedAtMillis = now,
                ),
            )
            return@withPromotionLock persist(deferred)
        }
        val entry = existing
        if (entry.createPhase == CheckRunCreatePhase.LEGACY) {
            warnLegacy(entry)
            return@withPromotionLock false
        }
        if (!identity.matches(entry)) {
            warnMismatch(identity)
            return@withPromotionLock false
        }
        if (entry.policyOutcome != null ||
            entry.publicationIntent?.origin == CheckRunPublicationOrigin.QUEUE_CANCELLATION
        ) return@withPromotionLock true
        if (entry.createPhase == CheckRunCreatePhase.COMPLETED ||
            (entry.createPhase == CheckRunCreatePhase.ABANDONED && entry.checkRunId != null)
        ) {
            return@withPromotionLock true
        }

        val externalId = entry.externalId ?: if (entry.checkRunId == null) externalIdFor(identity) else null
        if (entry.checkRunId == null && externalId == null) {
            LOG.warn("Cannot defer promotion ${identity.promotionId}: no stable Check Run correlation is available")
            return@withPromotionLock false
        }
        val phase = if (entry.checkRunId != null) {
            entry.createPhase
        } else {
            when (entry.createPhase) {
                // ABANDONED is a local tombstone for a create known not to
                // have produced a remote run. REJECTED, by contrast, may be
                // a permanent 4xx; keep it closed. RETRYABLE remains safe to
                // POST only after resolveUnassigned performs its exact lookup.
                CheckRunCreatePhase.ABANDONED -> CheckRunCreatePhase.RESERVED
                else -> entry.createPhase
            }
        }
        val deferred = entry.copy(
            externalId = externalId,
            desiredStatus = CheckRunStatus.COMPLETED,
            createPhase = phase,
            publicationIntent = if (entry.checkRunId == null) {
                val now = registry.nowMillis()
                DurableCheckRunPublicationIntent(
                    action = CheckRunPublicationAction.LOOKUP_ONLY,
                    request = null,
                    label = "recovery/lookup",
                    generation = (entry.publicationIntent?.generation ?: 0L) + 1L,
                    queuedAtMillis = now,
                    nextAttemptAtMillis = now,
                )
            } else {
                null
            },
        )
        if (deferred == entry) return@withPromotionLock true
        persist(deferred)
    }

    fun abandon(
        promotionId: Long,
        identity: CheckRunIdentity? = null,
        accessToken: String? = null,
        repo: RepoCoords? = null,
        apiBase: String = GitHubClient.DEFAULT_API_BASE,
        terminalRequest: CheckRunRequest? = null,
    ): Boolean {
        val preparation = registry.withPromotionLock(promotionId) {
            if (!registry.available) {
                warnRegistryUnavailable()
                return@withPromotionLock AbandonPreparation.Finished(false)
            }
            if (identity != null && identity.promotionId != promotionId) {
                LOG.warn("Refusing to abandon promotion $promotionId using a different Check Run identity")
                return@withPromotionLock AbandonPreparation.Finished(false)
            }
            val entry = registry.entry(promotionId) ?: run {
                if (identity == null) return@withPromotionLock AbandonPreparation.Finished(true)
                val persisted = persist(
                    OpenCheckRunRegistry.Entry(
                        promotionId = promotionId,
                        buildTypeExternalId = identity.buildTypeExternalId,
                        headSha = identity.headSha,
                        openedAt = registry.nowMillis(),
                        repoSlug = identity.repoSlug,
                        checkName = identity.checkName,
                        createPhase = CheckRunCreatePhase.ABANDONED,
                    ),
                )
                return@withPromotionLock AbandonPreparation.Finished(persisted)
            }
            if (entry.createPhase == CheckRunCreatePhase.LEGACY) {
                warnLegacy(entry)
                return@withPromotionLock AbandonPreparation.Finished(false)
            }
            val expectedIdentity = identity ?: entry.toIdentity() ?: run {
                LOG.warn("Cannot abandon promotion $promotionId: its Check Run identity is incomplete; keeping it open for reconciliation")
                return@withPromotionLock AbandonPreparation.Finished(false)
            }
            if (!expectedIdentity.matches(entry)) {
                warnMismatch(expectedIdentity)
                return@withPromotionLock AbandonPreparation.Finished(false)
            }
            if (entry.policyOutcome != null) return@withPromotionLock AbandonPreparation.Finished(true)
            if (terminalRequest == null && entry.publicationIntent?.request?.status == CheckRunStatus.COMPLETED) {
                return@withPromotionLock AbandonPreparation.Finished(true)
            }
            if (entry.createPhase == CheckRunCreatePhase.COMPLETED || entry.createPhase == CheckRunCreatePhase.ABANDONED) {
                return@withPromotionLock AbandonPreparation.Finished(true)
            }

            if (entry.checkRunId != null || entry.createPhase == CheckRunCreatePhase.POSTING || entry.createPhase == CheckRunCreatePhase.UNCERTAIN) {
                val token = accessToken
                val targetRepo = repo
                val request = terminalRequest
                if (token == null || targetRepo == null || request == null) {
                    LOG.warn("Cannot abandon promotion $promotionId: its GitHub Check Run may already exist; keeping it open for reconciliation")
                    return@withPromotionLock AbandonPreparation.Finished(false)
                }
                if (targetRepo.slug != expectedIdentity.repoSlug || request.name != expectedIdentity.checkName ||
                    request.headSha != expectedIdentity.headSha || request.status != CheckRunStatus.COMPLETED ||
                    request.conclusion == null
                ) {
                    LOG.warn("Refusing to abandon promotion $promotionId with a mismatched or nonterminal Check Run request")
                    return@withPromotionLock AbandonPreparation.Finished(false)
                }
                return@withPromotionLock AbandonPreparation.PublishTerminal(
                    expectedIdentity, token, targetRepo, apiBase, request,
                )
            }

            // RESERVED and explicit rejections are known not to have produced a
            // remote run. Tombstone them so a delayed queue callback cannot POST.
            val persisted = registry.save(
                entry.copy(createPhase = CheckRunCreatePhase.ABANDONED, pendingUpdate = false, publicationIntent = null),
            )
            if (!persisted) warnRegistryUnavailable() else registry.flush()
            AbandonPreparation.Finished(persisted)
        }

        return when (preparation) {
            is AbandonPreparation.Finished -> preparation.result
            is AbandonPreparation.PublishTerminal -> synchronized(workerLocks[lockIndex(promotionId)]) {
                // Re-read after acquiring the worker stripe so a newer local
                // lifecycle event or queue-removal owner cannot be overwritten.
                val current = registry.entry(promotionId) ?: return@synchronized false
                if (!preparation.identity.matches(current)) {
                    warnMismatch(preparation.identity)
                    return@synchronized false
                }
                if (current.policyOutcome != null || current.createPhase == CheckRunCreatePhase.COMPLETED) {
                    return@synchronized true
                }
                val assigned = if (current.checkRunId != null) current else
                    resolveUnassigned(
                        current,
                        preparation.identity,
                        preparation.accessToken,
                        preparation.repo,
                        preparation.apiBase,
                        createRequest = null,
                    ) ?: return@synchronized false
                if (assigned.checkRunId == null) {
                    LOG.warn("Could not resolve a GitHub Check Run for promotion $promotionId while abandoning it; keeping it open for reconciliation")
                    return@synchronized false
                }
                updateAssigned(
                    assigned,
                    preparation.identity,
                    preparation.accessToken,
                    preparation.repo,
                    preparation.request,
                    preparation.apiBase,
                    "abandoned",
                )
            }
        }
    }

    private fun publishLocked(
        identity: CheckRunIdentity,
        accessToken: String,
        repo: RepoCoords,
        request: CheckRunRequest,
        apiBase: String,
        label: String,
        generation: Long,
        policyOutcome: CheckRunPolicyOutcome?,
    ): Boolean {
        if (!checkUsable(identity, repo)) return false
        if (request.name != identity.checkName || request.headSha != identity.headSha) {
            LOG.warn("Refusing $label Check Run for promotion ${identity.promotionId}: request identity does not match its registry identity")
            return false
        }

        var entry = registry.entry(identity.promotionId)
        if (entry == null) {
            val externalId = externalIdFor(identity) ?: run {
                warnRegistryUnavailable()
                return false
            }
            entry = OpenCheckRunRegistry.Entry(
                promotionId = identity.promotionId,
                buildTypeExternalId = identity.buildTypeExternalId,
                headSha = identity.headSha,
                openedAt = registry.nowMillis(),
                repoSlug = identity.repoSlug,
                checkName = identity.checkName,
                // Persist a deterministic, identity-scoped correlation before
                // POST. It lets us recover a completed run after its terminal
                // local ledger row has aged out.
                externalId = externalId,
                desiredStatus = request.status,
                createPhase = CheckRunCreatePhase.RESERVED,
            )
            if (!persist(entry)) return false
        } else if (entry.createPhase == CheckRunCreatePhase.LEGACY) {
            warnLegacy(entry)
            return false
        } else if (!identity.matches(entry)) {
            warnMismatch(identity)
            return false
        }

        if (entry.policyOutcome != policyOutcome) {
            if (entry.policyOutcome != null || policyOutcome != null) {
                LOG.debug("Ignoring non-authoritative Check Run callback for promotion ${identity.promotionId} while a policy outcome owns it")
                return false
            }
        }
        if (policyOutcome != null && (!policyOutcome.committed || request.status != CheckRunStatus.COMPLETED ||
                request.conclusion != policyOutcome.conclusion)
        ) {
            LOG.warn("Refusing a mismatched policy Check Run outcome for promotion ${identity.promotionId}")
            return false
        }

        // A correction must run as its own durable generation, not as part
        // of the older result being acknowledged by this worker.
        val correctsFallback = entry.publicationIntent.cancellationCorrection() != null
        if (correctsFallback && entry.publicationIntent?.generation != generation) return true
        if (entry.createPhase == CheckRunCreatePhase.COMPLETED && !correctsFallback) return true
        if (entry.createPhase == CheckRunCreatePhase.ABANDONED) return false

        val lastDesired = entry.desiredStatus
        val desired = maxStatus(lastDesired, request.status)
        if (desired != entry.desiredStatus) {
            entry = entry.copy(desiredStatus = desired)
            if (!persistWorker(entry, identity)) return false
        }
        // A stale callback can carry old output fields as well as an old
        // status. Ignore it instead of PATCHing the newer status with stale
        // queue/start details.
        if (rank(request.status) < rank(lastDesired)) return true

        if (entry.checkRunId == null) {
            val resolved = resolveUnassigned(
                entry, identity, accessToken, repo, apiBase, createRequest = request.copy(status = desired),
            )
            if (resolved == null) return false
            entry = resolved
            if (entry.checkRunId == null) return false
            val correctsResolvedFallback = entry.publicationIntent.cancellationCorrection() != null
            if (correctsResolvedFallback && entry.publicationIntent?.generation != generation) return true
            if (rank(entry.confirmedStatus) >= rank(desired) && !correctsResolvedFallback) return true
        }

        return updateAssigned(entry, identity, accessToken, repo, request.copy(status = desired), apiBase, label)
    }

    private fun preparePolicyOutcomeLocked(identity: CheckRunIdentity, requested: CheckRunPolicyOutcome): Boolean {
        if (!registry.available) {
            warnRegistryUnavailable()
            return false
        }
        if (requested.committed || requested.previousPhase != null || requested.previousDesiredStatus != null ||
            !isValidPolicyOutcome(requested)
        ) {
            LOG.warn("Refusing an invalid policy outcome for promotion ${identity.promotionId}")
            return false
        }
        val existing = registry.entry(identity.promotionId)
        if (existing != null) {
            if (existing.createPhase == CheckRunCreatePhase.LEGACY) {
                warnLegacy(existing)
                return false
            }
            if (!identity.matches(existing)) {
                warnMismatch(identity)
                return false
            }
            val priorIntent = existing.policyOutcome
            if (priorIntent != null) {
                return samePolicyResult(priorIntent, requested)
            }
            if (existing.createPhase == CheckRunCreatePhase.POLICY_PENDING) return false
            if (existing.createPhase == CheckRunCreatePhase.COMPLETED) return false
            if (existing.createPhase == CheckRunCreatePhase.ABANDONED ||
                existing.createPhase == CheckRunCreatePhase.POSTING ||
                existing.createPhase == CheckRunCreatePhase.UNCERTAIN ||
                existing.pendingUpdate ||
                existing.checkRunId != null && existing.createPhase != CheckRunCreatePhase.ACTIVE
            ) {
                LOG.warn("Cannot reserve a policy outcome for promotion ${identity.promotionId}: its Check Run create/update state is not safely owned")
                return false
            }
        }
        val externalId = existing?.externalId ?: externalIdFor(identity) ?: run {
            LOG.warn("Cannot reserve a policy outcome for promotion ${identity.promotionId}: no stable Check Run correlation is available")
            return false
        }
        val prepared = requested.copy(
            previousPhase = existing?.createPhase,
            previousDesiredStatus = existing?.desiredStatus,
        )
        val entry = (existing ?: OpenCheckRunRegistry.Entry(
            promotionId = identity.promotionId,
            buildTypeExternalId = identity.buildTypeExternalId,
            headSha = identity.headSha,
            openedAt = registry.nowMillis(),
            repoSlug = identity.repoSlug,
            checkName = identity.checkName,
            externalId = externalId,
            desiredStatus = CheckRunStatus.QUEUED,
            createPhase = CheckRunCreatePhase.RESERVED,
        )).copy(
            externalId = externalId,
            desiredStatus = existing?.desiredStatus ?: CheckRunStatus.QUEUED,
            createPhase = CheckRunCreatePhase.POLICY_PENDING,
            policyOutcome = prepared,
        )
        return persist(entry)
    }

    private fun rollbackPolicyOutcomeLocked(identity: CheckRunIdentity): Boolean {
        val entry = registry.entry(identity.promotionId) ?: return false
        if (!identity.matches(entry)) {
            warnMismatch(identity)
            return false
        }
        val intent = entry.policyOutcome ?: return true
        if (intent.committed) {
            LOG.warn("Cannot roll back committed policy outcome for promotion ${identity.promotionId}")
            return false
        }
        val restored = entry.copy(
            policyOutcome = null,
            desiredStatus = intent.previousDesiredStatus ?: CheckRunStatus.QUEUED,
            createPhase = intent.previousPhase ?: CheckRunCreatePhase.RESERVED,
        )
        return persist(restored)
    }

    private fun commitPolicyOutcomeLocked(
        identity: CheckRunIdentity,
        repo: RepoCoords,
        label: String,
    ): Boolean {
        if (!checkUsable(identity, repo)) return false
        val entry = registry.entry(identity.promotionId) ?: return false
        if (!identity.matches(entry)) {
            warnMismatch(identity)
            return false
        }
        val intent = entry.policyOutcome ?: return false
        val committed = intent.copy(committed = true)
        // Only the first commit leaves POLICY_PENDING. A legacy committed
        // outcome may already have reached GitHub before the server stopped.
        val phase = if (intent.committed) entry.createPhase else intent.previousPhase ?: CheckRunCreatePhase.RESERVED
        val request = requestFor(committed, identity)
        if (intent.committed && entry.publicationIntent?.request == request) return true
        val publication = entry.publicationIntent ?: DurableCheckRunPublicationIntent(
            action = CheckRunPublicationAction.PUBLISH,
            request = request,
            label = label,
            generation = 1L,
            queuedAtMillis = registry.nowMillis(),
            nextAttemptAtMillis = registry.nowMillis(),
        )
        val next = entry.copy(
            createPhase = phase,
            desiredStatus = CheckRunStatus.COMPLETED,
            policyOutcome = committed,
            publicationKind = CheckRunPublicationKind.PROMOTION,
            publicationIntent = publication.copy(
                action = CheckRunPublicationAction.PUBLISH,
                request = request,
                label = label,
                generation = maxOf(publication.generation, entry.publicationIntent?.generation ?: 0L) +
                    if (entry.publicationIntent != null && entry.publicationIntent.generation == publication.generation) 1L else 0L,
                queuedAtMillis = registry.nowMillis(),
                attempts = 0,
                nextAttemptAtMillis = registry.nowMillis(),
                lastError = null,
                origin = CheckRunPublicationOrigin.LIFECYCLE,
                inferredWrite = null,
            ),
        )
        return persist(next)
    }

    private fun requestFor(outcome: CheckRunPolicyOutcome, identity: CheckRunIdentity) = CheckRunRequest(
        name = identity.checkName,
        headSha = identity.headSha,
        status = CheckRunStatus.COMPLETED,
        conclusion = outcome.conclusion,
        outputTitle = outcome.outputTitle,
        outputSummary = outcome.outputSummary,
        detailsUrl = outcome.detailsUrl,
    )

    private fun isValidPolicyOutcome(outcome: CheckRunPolicyOutcome): Boolean = when (outcome.kind) {
        PolicyOutcomeKind.FILTER_SKIP -> outcome.conclusion == CheckRunConclusion.SKIPPED &&
            outcome.verifiedBuildId == null && outcome.verifiedBuildNumber == null
        PolicyOutcomeKind.REUSED_SUCCESS -> outcome.conclusion == CheckRunConclusion.SUCCESS &&
            outcome.verifiedBuildId != null && outcome.verifiedBuildId > 0 && !outcome.verifiedBuildNumber.isNullOrBlank()
    } && outcome.outputTitle.isNotBlank() && outcome.outputSummary.isNotBlank()

    private fun samePolicyResult(a: CheckRunPolicyOutcome, b: CheckRunPolicyOutcome): Boolean =
        a.kind == b.kind && a.conclusion == b.conclusion && a.outputTitle == b.outputTitle &&
            a.outputSummary == b.outputSummary && a.detailsUrl == b.detailsUrl &&
            a.verifiedBuildId == b.verifiedBuildId && a.verifiedBuildNumber == b.verifiedBuildNumber

    /** Lookup first. Only a never-started reservation or a known retryable rejection may POST. */
    private fun resolveUnassigned(
        original: OpenCheckRunRegistry.Entry,
        identity: CheckRunIdentity,
        accessToken: String,
        repo: RepoCoords,
        apiBase: String,
        createRequest: CheckRunRequest?,
    ): OpenCheckRunRegistry.Entry? {
        val externalId = original.externalId ?: run {
            LOG.warn("Check Run identity for promotion ${identity.promotionId} has no persisted external_id; refusing to create or recover another run")
            return null
        }
        val found = gitHubClient.findCheckRunByExternalId(
            accessToken, repo, identity.headSha, identity.checkName, externalId, apiBase,
        )
        when (found) {
            is CheckRunLookup.Found -> {
                val run = found.checkRun
                if (!isExpectedRun(run, identity, externalId)) {
                    LOG.warn("Check Run lookup for promotion ${identity.promotionId} returned a mismatched identity; leaving it unchanged")
                    return null
                }
                val adopted = original.copy(
                    checkRunId = run.id,
                    desiredStatus = maxStatus(original.desiredStatus, run.status),
                    confirmedStatus = run.status,
                    createPhase = if (run.status == CheckRunStatus.COMPLETED) CheckRunCreatePhase.COMPLETED else CheckRunCreatePhase.ACTIVE,
                    pendingUpdate = false,
                )
                if (!persistWorker(adopted, identity)) return null
                return registry.entry(identity.promotionId)
            }
            CheckRunLookup.Ambiguous -> {
                LOG.warn("Multiple GitHub Check Runs match promotion ${identity.promotionId}; refusing to guess an id")
                return null
            }
            CheckRunLookup.Unavailable -> {
                LOG.warn("Could not resolve GitHub Check Run identity for promotion ${identity.promotionId}; no create or update was attempted")
                return null
            }
            CheckRunLookup.NotFound -> Unit
        }

        if (createRequest == null) return null
        val (posting, requestToCreate) = registry.withPromotionLock(identity.promotionId) {
            val latest = registry.entry(identity.promotionId) ?: return@withPromotionLock null
            if (!identity.matches(latest) || latest.policyOutcome != original.policyOutcome) return@withPromotionLock null
            val latestIntent = latest.publicationIntent
            if (latestIntent?.action == CheckRunPublicationAction.LOOKUP_ONLY) return@withPromotionLock null
            if (latest.createPhase != CheckRunCreatePhase.RESERVED && latest.createPhase != CheckRunCreatePhase.RETRYABLE) {
                LOG.warn("GitHub Check Run create for promotion ${identity.promotionId} has an uncertain or rejected outcome; waiting for exact external_id recovery")
                return@withPromotionLock null
            }
            val request = latestIntent?.request ?: createRequest
            val next = latest.copy(
                desiredStatus = maxStatus(latest.desiredStatus, request.status),
                createPhase = CheckRunCreatePhase.POSTING,
                publicationIntent = latestIntent.armFallbackWrite(),
            )
            if (persistWorker(next, identity)) PreparedWrite(next, request) else null
        } ?: return null
        return when (val result = gitHubClient.createCheckRun(
            accessToken,
            repo,
            requestToCreate.copy(
                name = identity.checkName,
                headSha = identity.headSha,
                status = requestToCreate.status,
                externalId = externalId,
            ),
            apiBase,
        )) {
            is CheckRunCreateResult.Created -> {
                val confirmed = posting.copy(
                    checkRunId = result.checkRunId,
                    confirmedStatus = requestToCreate.status,
                    createPhase = if (requestToCreate.status == CheckRunStatus.COMPLETED) {
                        CheckRunCreatePhase.COMPLETED
                    } else {
                        CheckRunCreatePhase.ACTIVE
                    },
                    pendingUpdate = false,
                )
                if (!persistWorker(confirmed, identity)) null else registry.entry(identity.promotionId)
            }
            is CheckRunCreateResult.Rejected -> {
                // Authentication and rate-limit rejections are safe to retry on a
                // later lifecycle/reconciliation event, but only after the exact
                // external_id lookup above confirms that no run exists.
                val phase = if (result.retryable) CheckRunCreatePhase.RETRYABLE else CheckRunCreatePhase.REJECTED
                persistWorker(posting.copy(createPhase = phase), identity, posting.publicationIntent.fallbackWrite())
                LOG.warn("GitHub rejected Check Run create for promotion ${identity.promotionId} with HTTP ${result.statusCode}")
                null
            }
            CheckRunCreateResult.Uncertain -> {
                persistWorker(posting.copy(createPhase = CheckRunCreatePhase.UNCERTAIN), identity)
                null
            }
        }
    }

    private fun updateAssigned(
        original: OpenCheckRunRegistry.Entry,
        identity: CheckRunIdentity,
        accessToken: String,
        repo: RepoCoords,
        request: CheckRunRequest,
        apiBase: String,
        label: String,
    ): Boolean {
        val checkRunId = original.checkRunId ?: return false
        val externalId = original.externalId ?: return false
        val desired = maxStatus(original.desiredStatus, request.status)
        val correction = original.publicationIntent.cancellationCorrection()

        if (original.pendingUpdate || (correction != null && original.confirmedStatus == CheckRunStatus.COMPLETED)) {
            val remote = gitHubClient.getCheckRun(accessToken, repo, checkRunId, apiBase)
            if (remote == null || remote.id != checkRunId || !isExpectedRun(remote, identity, externalId)) {
                LOG.warn("Could not verify the last Check Run update for promotion ${identity.promotionId}; no PATCH was retried")
                return false
            }
            val reachedDesiredStatus = rank(remote.status) >= rank(desired)
            if (reachedDesiredStatus && (correction == null || remote.conclusion == CheckRunConclusion.CANCELLED)) {
                val verified = original.copy(
                    confirmedStatus = remote.status,
                    pendingUpdate = false,
                    createPhase = if (remote.status == CheckRunStatus.COMPLETED) CheckRunCreatePhase.COMPLETED else CheckRunCreatePhase.ACTIVE,
                )
                return persistWorker(verified, identity)
            }
            // An uncertain fallback may still reach GitHub. Do not send a
            // contradictory result until we can see that specific conclusion.
            if (correction != null && (!reachedDesiredStatus || remote.conclusion != correction.conclusion)) {
                LOG.warn("Could not verify the inferred Check Run conclusion for promotion ${identity.promotionId}; leaving the cancellation pending")
                return false
            }
        }

        if (correction == null && desired == CheckRunStatus.COMPLETED && original.confirmedStatus == CheckRunStatus.COMPLETED) {
            return persistWorker(original.copy(createPhase = CheckRunCreatePhase.COMPLETED, pendingUpdate = false), identity)
        }
        if (rank(request.status) < rank(desired)) return true

        val (patching, currentRequest) = registry.withPromotionLock(identity.promotionId) {
            val current = registry.entry(identity.promotionId) ?: return@withPromotionLock null
            if (!identity.matches(current) || current.policyOutcome != original.policyOutcome) return@withPromotionLock null
            val currentIntent = current.publicationIntent
            if (currentIntent.cancellationCorrection() != correction ||
                (correction != null && currentIntent?.generation != original.publicationIntent?.generation)
            ) return@withPromotionLock null
            val latestRequest = currentIntent?.takeIf { it.action == CheckRunPublicationAction.PUBLISH }?.request ?: request
            val currentDesired = maxStatus(current.desiredStatus, latestRequest.status)
            val next = current.copy(
                desiredStatus = currentDesired,
                pendingUpdate = true,
                publicationIntent = currentIntent.armFallbackWrite(),
            )
            if (persistWorker(next, identity)) PreparedWrite(next, latestRequest.copy(status = currentDesired, externalId = null)) else null
        } ?: return false
        return when (val result = gitHubClient.updateCheckRun(accessToken, repo, checkRunId, currentRequest, apiBase)) {
            CheckRunUpdateResult.Accepted -> {
                val confirmed = patching.copy(
                    confirmedStatus = currentRequest.status,
                    pendingUpdate = false,
                    createPhase = if (currentRequest.status == CheckRunStatus.COMPLETED) CheckRunCreatePhase.COMPLETED else CheckRunCreatePhase.ACTIVE,
                )
                val saved = persistWorker(confirmed, identity)
                if (!saved) LOG.warn("GitHub accepted the $label Check Run update for promotion ${identity.promotionId}, but its id could not be saved; the registry will retry persistence")
                saved
            }
            is CheckRunUpdateResult.Rejected -> {
                persistWorker(patching.copy(pendingUpdate = false), identity, patching.publicationIntent.fallbackWrite())
                LOG.warn("GitHub rejected the $label Check Run update for promotion ${identity.promotionId} with HTTP ${result.statusCode}")
                false
            }
            CheckRunUpdateResult.Uncertain -> {
                persistWorker(patching, identity)
                LOG.warn("GitHub Check Run update for promotion ${identity.promotionId} had an uncertain response; it will be verified before another PATCH")
                false
            }
        }
    }

    private fun DurableCheckRunPublicationIntent?.armFallbackWrite(): DurableCheckRunPublicationIntent? {
        if (this?.origin != CheckRunPublicationOrigin.FALLBACK) return this
        val conclusion = request?.conclusion ?: return this
        return copy(inferredWrite = InferredCheckRunWrite(generation, conclusion))
    }

    private fun DurableCheckRunPublicationIntent?.fallbackWrite(): InferredCheckRunWrite? =
        this?.takeIf { it.origin == CheckRunPublicationOrigin.FALLBACK }?.inferredWrite

    private fun DurableCheckRunPublicationIntent?.cancellationCorrection(): InferredCheckRunWrite? =
        this?.takeIf { it.origin == CheckRunPublicationOrigin.QUEUE_CANCELLATION }?.inferredWrite

    private fun processRecovery(
        identity: CheckRunIdentity,
        accessToken: String,
        repo: RepoCoords,
        apiBase: String,
        intent: DurableCheckRunPublicationIntent,
    ): CheckRunPublicationAttempt {
        var entry = registry.entry(identity.promotionId) ?: return CheckRunPublicationAttempt.BLOCKED
        if (!identity.matches(entry) || entry.publicationKind != CheckRunPublicationKind.PROMOTION) {
            warnMismatch(identity)
            return CheckRunPublicationAttempt.BLOCKED
        }
        if (entry.checkRunId != null) {
            acknowledgePublication(identity, intent.generation)
            return CheckRunPublicationAttempt.ACKNOWLEDGED
        }
        if (entry.createPhase == CheckRunCreatePhase.LEGACY) {
            warnLegacy(entry)
            return CheckRunPublicationAttempt.BLOCKED
        }
        val externalId = entry.externalId ?: return CheckRunPublicationAttempt.BLOCKED
        val found = gitHubClient.findCheckRunByExternalId(
            accessToken, repo, identity.headSha, identity.checkName, externalId, apiBase,
        )
        return when (found) {
            is CheckRunLookup.Found -> {
                val run = found.checkRun
                if (!isExpectedRun(run, identity, externalId)) {
                    LOG.warn("Check Run lookup for promotion ${identity.promotionId} returned a mismatched identity; leaving it unchanged")
                    return CheckRunPublicationAttempt.BLOCKED
                }
                val adopted = entry.copy(
                    checkRunId = run.id,
                    desiredStatus = maxStatus(entry.desiredStatus, run.status),
                    confirmedStatus = run.status,
                    createPhase = if (run.status == CheckRunStatus.COMPLETED) CheckRunCreatePhase.COMPLETED else CheckRunCreatePhase.ACTIVE,
                    pendingUpdate = false,
                )
                if (!persistWorker(adopted, identity)) return CheckRunPublicationAttempt.RETRYABLE_FAILURE
                acknowledgePublication(identity, intent.generation)
                CheckRunPublicationAttempt.ACKNOWLEDGED
            }
            CheckRunLookup.NotFound -> if (entry.createPhase == CheckRunCreatePhase.REJECTED) {
                finishRejectedPublication(identity, intent)
            } else CheckRunPublicationAttempt.RETRYABLE_FAILURE
            CheckRunLookup.Ambiguous -> {
                LOG.warn("Multiple GitHub Check Runs match promotion ${identity.promotionId}; refusing to guess an id")
                CheckRunPublicationAttempt.BLOCKED
            }
            CheckRunLookup.Unavailable -> CheckRunPublicationAttempt.RETRYABLE_FAILURE
        }
    }

    // A definitive create rejection is not a temporary gate. Retain the
    // phase (no further POST), retiring only this generation. A later
    // callback may still recover a run by exact external id.
    private fun finishRejectedPublication(
        identity: CheckRunIdentity,
        intent: DurableCheckRunPublicationIntent,
    ): CheckRunPublicationAttempt =
        if (acknowledgePublication(identity, intent.generation)) CheckRunPublicationAttempt.PERMANENT_REJECTION
        else CheckRunPublicationAttempt.BLOCKED

    private fun acknowledgePublication(identity: CheckRunIdentity, generation: Long): Boolean =
        registry.withPromotionLock(identity.promotionId) {
            val current = registry.entry(identity.promotionId) ?: return@withPromotionLock false
            if (!identity.matches(current)) return@withPromotionLock false
            val intent = current.publicationIntent ?: return@withPromotionLock true
            if (intent.generation != generation) return@withPromotionLock false
            persist(current.copy(publicationIntent = null))
        }

    /** Merge a worker's remote result with callback state written while HTTP was in flight. */
    private fun persistWorker(
        candidate: OpenCheckRunRegistry.Entry,
        identity: CheckRunIdentity,
        rejectedWrite: InferredCheckRunWrite? = null,
    ): Boolean = registry.withPromotionLock(identity.promotionId) {
            val current = registry.entry(identity.promotionId) ?: return@withPromotionLock false
            if (!identity.matches(current) || !identity.matches(candidate)) {
                warnMismatch(identity)
                return@withPromotionLock false
            }
            if (current.publicationKind != CheckRunPublicationKind.PROMOTION ||
                current.createPhase == CheckRunCreatePhase.POLICY_PENDING ||
                current.policyOutcome != candidate.policyOutcome
            ) return@withPromotionLock false
            val currentIntent = current.publicationIntent
            val candidateIntent = candidate.publicationIntent
            val latestIntent = when {
                currentIntent == null -> candidateIntent
                candidateIntent == null -> currentIntent
                currentIntent.generation > candidateIntent.generation -> currentIntent
                else -> candidateIntent
            }?.let {
                if (rejectedWrite != null && it.inferredWrite == rejectedWrite) it.copy(inferredWrite = null) else it
            }
            val phase = when (current.createPhase) {
                CheckRunCreatePhase.COMPLETED, CheckRunCreatePhase.ABANDONED -> current.createPhase
                else -> candidate.createPhase
            }
            val merged = candidate.copy(
                checkRunId = candidate.checkRunId ?: current.checkRunId,
                externalId = candidate.externalId ?: current.externalId,
                desiredStatus = maxStatus(current.desiredStatus, candidate.desiredStatus ?: current.desiredStatus ?: CheckRunStatus.QUEUED),
                confirmedStatus = maxStatusOrNull(current.confirmedStatus, candidate.confirmedStatus),
                createPhase = phase,
                policyOutcome = current.policyOutcome,
                publicationKind = current.publicationKind,
                publicationIntent = latestIntent,
            )
            persist(merged)
        }

    private fun persist(entry: OpenCheckRunRegistry.Entry): Boolean {
        if (!registry.available) {
            warnRegistryUnavailable()
            return false
        }
        if (!registry.save(entry)) {
            warnRegistryUnavailable()
            return false
        }
        if (!registry.flush()) {
            LOG.warn("Could not persist Check Run registry at ${registry.path}; no GitHub operation will continue until it can be saved")
            return false
        }
        return true
    }

    private fun checkUsable(identity: CheckRunIdentity, repo: RepoCoords): Boolean {
        if (!registry.available) {
            warnRegistryUnavailable()
            return false
        }
        if (repo.slug != identity.repoSlug) {
            LOG.warn("Refusing Check Run for promotion ${identity.promotionId}: repository does not match its stored identity")
            return false
        }
        return true
    }

    private fun isExpectedRun(run: CheckRunSummary, identity: CheckRunIdentity, externalId: String): Boolean =
        run.externalId == externalId && run.name == identity.checkName && run.headSha == identity.headSha

    private fun warnLegacy(entry: OpenCheckRunRegistry.Entry) {
        LOG.warn("Legacy Check Run entry for promotion ${entry.promotionId} has no GitHub run id or external_id; refusing to guess which run to update. Close the orphaned run if needed, then queue a new promotion")
    }

    private fun warnMismatch(identity: CheckRunIdentity) {
        LOG.warn("Check Run identity for promotion ${identity.promotionId} no longer matches its durable registry entry; refusing to reuse it")
    }

    private fun warnRegistryUnavailable() {
        LOG.warn("Check Run registry at ${registry.path} is unavailable or corrupt; refusing to create or guess a GitHub run id")
    }

    private fun OpenCheckRunRegistry.Entry.toIdentity(): CheckRunIdentity? {
        val repo = repoSlug ?: return null
        val name = checkName ?: return null
        return CheckRunIdentity(promotionId, buildTypeExternalId, repo, name, headSha)
    }

    private fun externalIdFor(identity: CheckRunIdentity): String? {
        val namespace = registry.correlationNamespace() ?: return null
        val fields = listOf(
            namespace,
            identity.promotionId.toString(),
            identity.buildTypeExternalId,
            identity.repoSlug,
            identity.checkName,
            identity.headSha,
        )
        val canonical = fields.joinToString("") { "${it.length}:$it" }
        val digest = MessageDigest.getInstance("SHA-256").digest(canonical.toByteArray(Charsets.UTF_8))
        val hex = digest.joinToString("") { (it.toInt() and 0xff).toString(16).padStart(2, '0') }
        return "tcgh:v2:$hex"
    }

    private fun maxStatus(first: CheckRunStatus?, second: CheckRunStatus): CheckRunStatus =
        first?.takeIf { rank(it) >= rank(second) } ?: second

    private fun maxStatusOrNull(first: CheckRunStatus?, second: CheckRunStatus?): CheckRunStatus? = when {
        first == null -> second
        second == null -> first
        rank(first) >= rank(second) -> first
        else -> second
    }

    private fun rank(status: CheckRunStatus?): Int = when (status) {
        CheckRunStatus.QUEUED -> 0
        CheckRunStatus.IN_PROGRESS -> 1
        CheckRunStatus.COMPLETED -> 2
        null -> -1
    }

    private fun lockIndex(promotionId: Long): Int =
        (promotionId xor (promotionId ushr 32)).toInt().and(Int.MAX_VALUE) % workerLocks.size

    companion object {
        private val LOG = Logger.getInstance(CheckRunLifecycleCoordinator::class.java.name)
    }
}

enum class CheckRunPublicationAttempt {
    ACKNOWLEDGED,
    RETRYABLE_FAILURE,
    PERMANENT_REJECTION,
    BLOCKED,
}
