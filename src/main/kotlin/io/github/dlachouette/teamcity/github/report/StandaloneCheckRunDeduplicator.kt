package io.github.dlachouette.teamcity.github.report

import com.intellij.openapi.diagnostic.Logger
import io.github.dlachouette.teamcity.github.api.CheckRunRequest
import io.github.dlachouette.teamcity.github.api.CheckRunStatus
import java.nio.ByteBuffer
import java.security.MessageDigest

/** Durable webhook-only deduplication for standalone creates without external_id. */
internal class StandaloneCheckRunDeduplicator(private val registry: OpenCheckRunRegistry) {

    fun enqueueOnce(
        identity: CheckRunIdentity,
        kind: CheckRunPublicationKind,
        request: CheckRunRequest,
        label: String,
    ): Boolean {
        require(kind != CheckRunPublicationKind.PROMOTION)
        if (request.status != CheckRunStatus.COMPLETED || request.conclusion == null ||
            request.name != identity.checkName || request.headSha != identity.headSha
        ) return false

        val id = syntheticPromotionId(identity, kind)
        val durableIdentity = identity.copy(promotionId = id)
        return registry.withPromotionLock(id) {
            if (!registry.available) return@withPromotionLock false
            val existing = registry.entry(id)
            if (existing != null) {
                if (!durableIdentity.matches(existing)) {
                    LOG.warn("Standalone Check Run deduplication key collision for ${identity.buildTypeExternalId}@${identity.headSha}; refusing another POST")
                    return@withPromotionLock false
                }
                if (existing.createPhase == CheckRunCreatePhase.REJECTED && existing.publicationIntent == null) {
                    if (!registry.deleteAndFlush(id)) return@withPromotionLock false
                } else {
                    return@withPromotionLock false
                }
            }
            val now = registry.nowMillis()
            val entry = OpenCheckRunRegistry.Entry(
                promotionId = id,
                buildTypeExternalId = durableIdentity.buildTypeExternalId,
                headSha = durableIdentity.headSha,
                openedAt = now,
                repoSlug = durableIdentity.repoSlug,
                checkName = durableIdentity.checkName,
                externalId = null,
                desiredStatus = CheckRunStatus.COMPLETED,
                createPhase = CheckRunCreatePhase.RESERVED,
                publicationKind = kind,
                publicationIntent = DurableCheckRunPublicationIntent(
                    action = CheckRunPublicationAction.PUBLISH,
                    request = request.copy(externalId = null, annotations = request.annotations.toList()),
                    label = label,
                    generation = 1,
                    queuedAtMillis = now,
                    nextAttemptAtMillis = now,
                ),
            )
            registry.save(entry) && registry.flush()
        }
    }

    internal fun syntheticPromotionId(identity: CheckRunIdentity, kind: CheckRunPublicationKind): Long {
        require(kind != CheckRunPublicationKind.PROMOTION)
        val canonical = listOf(
            identity.buildTypeExternalId,
            identity.headSha,
        ).joinToString("") { "${it.length}:$it" }
        val digest = MessageDigest.getInstance("SHA-256").digest(canonical.toByteArray(Charsets.UTF_8))
        val highBits = ByteBuffer.wrap(digest, 0, Long.SIZE_BYTES).long and Long.MAX_VALUE
        return -(highBits.takeIf { it != 0L } ?: 1L)
    }

    companion object {
        private val LOG = Logger.getInstance(StandaloneCheckRunDeduplicator::class.java.name)
    }
}
