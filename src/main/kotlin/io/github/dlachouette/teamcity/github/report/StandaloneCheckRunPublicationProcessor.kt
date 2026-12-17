package io.github.dlachouette.teamcity.github.report

import com.intellij.openapi.diagnostic.Logger
import io.github.dlachouette.teamcity.github.api.CheckRunCreateResult
import io.github.dlachouette.teamcity.github.api.CheckRunRequest
import io.github.dlachouette.teamcity.github.api.CheckRunStatus
import io.github.dlachouette.teamcity.github.api.GitHubClient
import io.github.dlachouette.teamcity.github.api.RepoCoords
import io.github.dlachouette.teamcity.github.web.BridgeMetrics

/** Publishes webhook-only runs, whose lack of an external_id requires stricter uncertain-write handling. */
internal class StandaloneCheckRunPublicationProcessor(
    private val registry: OpenCheckRunRegistry,
    private val gitHubClient: GitHubClient,
    private val metrics: BridgeMetrics,
) {

    fun process(
        entry: OpenCheckRunRegistry.Entry,
        identity: CheckRunIdentity,
        repo: RepoCoords,
        accessToken: String,
        apiBase: String,
    ): CheckRunPublicationAttempt {
        val intent = entry.publicationIntent ?: return CheckRunPublicationAttempt.ACKNOWLEDGED
        if (entry.publicationKind == CheckRunPublicationKind.PROMOTION ||
            intent.action != CheckRunPublicationAction.PUBLISH || intent.request == null ||
            intent.request.name != identity.checkName || intent.request.headSha != identity.headSha ||
            intent.request.status != CheckRunStatus.COMPLETED || intent.request.conclusion == null
        ) return CheckRunPublicationAttempt.BLOCKED

        if (entry.createPhase == CheckRunCreatePhase.POSTING) {
            val recoveredAsUncertain = updateEntry(identity, entry.publicationKind, intent.generation) {
                it.copy(createPhase = CheckRunCreatePhase.UNCERTAIN, publicationIntent = null)
            }
            if (recoveredAsUncertain != null) {
                LOG.warn("Standalone Check Run POST for ${identity.repoSlug}@${identity.headSha} was interrupted; its dedup key remains closed because no external_id lookup is available")
                metrics.inc(BridgeMetrics.CHECK_RUNS_FAILED)
                metrics.inc(BridgeMetrics.CHECK_RUN_PUBLICATION_FAILURES)
                return CheckRunPublicationAttempt.ACKNOWLEDGED
            }
            return CheckRunPublicationAttempt.RETRYABLE_FAILURE
        }
        if (entry.createPhase == CheckRunCreatePhase.UNCERTAIN || entry.createPhase == CheckRunCreatePhase.COMPLETED) {
            updateEntry(identity, entry.publicationKind, intent.generation) {
                it.copy(publicationIntent = null)
            }
            return CheckRunPublicationAttempt.ACKNOWLEDGED
        }
        if (entry.createPhase != CheckRunCreatePhase.RESERVED && entry.createPhase != CheckRunCreatePhase.RETRYABLE) {
            return CheckRunPublicationAttempt.BLOCKED
        }

        val posting = updateEntry(identity, entry.publicationKind, intent.generation) {
            it.copy(createPhase = CheckRunCreatePhase.POSTING)
        } ?: return CheckRunPublicationAttempt.RETRYABLE_FAILURE

        val result = try {
            gitHubClient.createCheckRun(
                accessToken,
                repo,
                posting.publicationIntent?.request?.copy(externalId = null) ?: intent.request.copy(externalId = null),
                apiBase,
            )
        } catch (e: Exception) {
            LOG.warn("Standalone Check Run POST failed ambiguously for ${identity.repoSlug}@${identity.headSha}: ${e.message}", e)
            CheckRunCreateResult.Uncertain
        }

        return when (result) {
            is CheckRunCreateResult.Created -> {
                val saved = updateEntry(identity, entry.publicationKind, intent.generation) {
                    it.copy(
                        checkRunId = result.checkRunId,
                        confirmedStatus = CheckRunStatus.COMPLETED,
                        desiredStatus = CheckRunStatus.COMPLETED,
                        createPhase = CheckRunCreatePhase.COMPLETED,
                        publicationIntent = null,
                    )
                }
                if (saved == null) CheckRunPublicationAttempt.RETRYABLE_FAILURE else {
                    metrics.inc(BridgeMetrics.CHECK_RUNS_POSTED)
                    CheckRunPublicationAttempt.ACKNOWLEDGED
                }
            }
            CheckRunCreateResult.Uncertain -> {
                val saved = updateEntry(identity, entry.publicationKind, intent.generation) {
                    it.copy(createPhase = CheckRunCreatePhase.UNCERTAIN, publicationIntent = null)
                }
                if (saved == null) CheckRunPublicationAttempt.RETRYABLE_FAILURE else {
                    LOG.warn("Standalone Check Run POST outcome is uncertain for ${identity.repoSlug}@${identity.headSha}; its durable dedup key suppresses duplicate webhook posts")
                    metrics.inc(BridgeMetrics.CHECK_RUNS_FAILED)
                    metrics.inc(BridgeMetrics.CHECK_RUN_PUBLICATION_FAILURES)
                    CheckRunPublicationAttempt.ACKNOWLEDGED
                }
            }
            is CheckRunCreateResult.Rejected -> {
                if (result.retryable) {
                    val retained = updateEntry(identity, entry.publicationKind, intent.generation) {
                        it.copy(createPhase = CheckRunCreatePhase.RETRYABLE)
                    }
                    if (retained == null) return CheckRunPublicationAttempt.RETRYABLE_FAILURE
                    LOG.warn("Standalone Check Run POST was explicitly rejected with HTTP ${result.statusCode} for ${identity.repoSlug}@${identity.headSha}; retaining its intent for bounded retry")
                    metrics.inc(BridgeMetrics.CHECK_RUNS_FAILED)
                    return CheckRunPublicationAttempt.RETRYABLE_FAILURE
                }
                val released = registry.withPromotionLock(identity.promotionId) {
                    val current = registry.entry(identity.promotionId) ?: return@withPromotionLock false
                    if (current.publicationKind != entry.publicationKind || !identity.matches(current) ||
                        current.publicationIntent?.generation != intent.generation
                    ) return@withPromotionLock false
                    val rejected = current.copy(createPhase = CheckRunCreatePhase.REJECTED, publicationIntent = null)
                    registry.save(rejected) && registry.flush() && registry.deleteAndFlush(identity.promotionId)
                }
                if (!released) CheckRunPublicationAttempt.RETRYABLE_FAILURE else {
                    LOG.warn("Standalone Check Run POST was permanently rejected with HTTP ${result.statusCode} for ${identity.repoSlug}@${identity.headSha}; its dedup key was released")
                    metrics.inc(BridgeMetrics.CHECK_RUNS_FAILED)
                    metrics.inc(BridgeMetrics.CHECK_RUN_PUBLICATION_FAILURES)
                    CheckRunPublicationAttempt.ACKNOWLEDGED
                }
            }
        }
    }

    private fun updateEntry(
        identity: CheckRunIdentity,
        kind: CheckRunPublicationKind,
        generation: Long,
        update: (OpenCheckRunRegistry.Entry) -> OpenCheckRunRegistry.Entry,
    ): OpenCheckRunRegistry.Entry? = registry.withPromotionLock(identity.promotionId) {
        val current = registry.entry(identity.promotionId) ?: return@withPromotionLock null
        if (current.publicationKind != kind || !identity.matches(current) ||
            current.publicationIntent?.generation != generation
        ) return@withPromotionLock null
        val next = update(current)
        if (registry.save(next) && registry.flush()) next else null
    }

    companion object {
        private val LOG = Logger.getInstance(StandaloneCheckRunPublicationProcessor::class.java.name)
    }
}
