package io.github.dlachouette.teamcity.github.report

import com.intellij.openapi.diagnostic.Logger
import io.github.dlachouette.teamcity.github.api.CheckRunConclusion
import io.github.dlachouette.teamcity.github.api.CheckRunRequest
import io.github.dlachouette.teamcity.github.api.CheckRunStatus
import io.github.dlachouette.teamcity.github.feature.BridgeFeatureConfig
import jetbrains.buildServer.serverSide.SBuild
import jetbrains.buildServer.serverSide.SBuildType
import jetbrains.buildServer.serverSide.WebLinks

// Posts webhook-only "Skipped: …" Check Runs when a policy decision has
// no TeamCity promotion identity to attach to. Queue-cleaner outcomes use
// the durable promotion lifecycle owned by BuildStatusCheckRunPublisher.
//
// Idempotent via a durable per-(sha, BuildType) key shared by skipped and
// reused-success webhook outcomes. Since these standalone requests have no
// external_id, an ambiguous create keeps the key closed after restart; only
// a permanent explicit rejection releases it. Retryable explicit rejections
// keep the intent for the shared worker's safe backoff retry.
class DraftCheckRunReporter(
    private val webLinks: WebLinks,
    private val checkRunPublisher: BuildStatusCheckRunPublisher,
) {

    fun postSkippedCheckRun(
        buildType: SBuildType,
        config: BridgeFeatureConfig,
        prNumber: Int,
        headSha: String,
        reason: SkipReason,
        headRef: String? = null,
    ): Boolean {
        if (!config.publishChecks || config.repo.slug.isBlank()) return false
        if (!config.prTriggerEnabled) return false
        if (headSha.isBlank()) return false

        val detailsUrl = safeUrl { webLinks.getConfigurationHomePageUrl(buildType) }

        val (title, summary) = reason.titleAndSummary(prNumber, headRef)
        val request = CheckRunRequest(
            name = checkRunName(buildType),
            headSha = headSha,
            status = CheckRunStatus.COMPLETED,
            conclusion = CheckRunConclusion.SKIPPED,
            outputTitle = title,
            outputSummary = summary,
            detailsUrl = detailsUrl,
        )

        val queued = checkRunPublisher.enqueueStandaloneCheckRun(
            buildType = buildType,
            config = config,
            request = request,
            kind = CheckRunPublicationKind.STANDALONE_SKIP,
            label = "webhook/skipped/${reason.name.lowercase()}",
        )
        if (queued) {
            LOG.info("Queued durable Skipped Check Run for ${config.repo.slug}@$headSha (${buildType.externalId}) — reason=${reason.name}")
        }
        return queued
    }

    // Report the success reused for a queued build that was dropped as
    // redundant. The Check Run is attached to the queued promotion's commit;
    // its details link points at the build that actually ran.
    fun postReusedSuccess(
        buildType: SBuildType,
        config: BridgeFeatureConfig,
        headSha: String,
        reused: SBuild,
    ): Boolean {
        if (!config.publishChecks || config.repo.slug.isBlank() || headSha.isBlank()) return false

        val request = CheckRunRequest(
            name = checkRunName(buildType),
            headSha = headSha,
            status = CheckRunStatus.COMPLETED,
            conclusion = CheckRunConclusion.SUCCESS,
            outputTitle = "Build passed (reused #${reused.buildNumber})",
            outputSummary = "This commit already passed in build #${reused.buildNumber}; " +
                "the queued build was dropped instead of reproducing a known result.",
            detailsUrl = safeUrl { webLinks.getViewResultsUrl(reused) },
        )
        val queued = checkRunPublisher.enqueueStandaloneCheckRun(
            buildType = buildType,
            config = config,
            request = request,
            kind = CheckRunPublicationKind.STANDALONE_REUSE,
            label = "webhook/reused-success",
        )
        if (queued) LOG.info("Queued durable reused-success Check Run for ${config.repo.slug}@$headSha (${buildType.externalId})")
        return queued
    }

    companion object {
        private val LOG = Logger.getInstance(DraftCheckRunReporter::class.java.name)
    }
}

// Reasons surfaced by `postSkippedCheckRun`. Each maps to a fixed
// title + summary template so the GitHub UI's "Checks" panel shows
// a consistent message and the user can tell apart draft-deferred
// skips from branch-out-of-scope skips at a glance.
enum class SkipReason {
    DRAFT_PR,
    BRANCH_FILTER,
    PATH_FILTER,
    METADATA_FILTER;

    fun titleAndSummary(prNumber: Int, headRef: String?): Pair<String, String> = when (this) {
        DRAFT_PR -> "Skipped: draft PR" to
            "PR #$prNumber is in draft state and this BuildType is configured to skip drafts. " +
                "It will run automatically once the PR is marked ready for review."
        BRANCH_FILTER -> {
            val branch = headRef?.takeIf { it.isNotBlank() } ?: "(unknown)"
            "Skipped: branch out of scope" to
                "PR source branch '$branch' does not match this BuildType's branch filter; " +
                    "no build was triggered for this revision."
        }
        PATH_FILTER -> "Skipped: paths out of scope" to
            "None of the files changed in PR #$prNumber match this BuildType's path filter; " +
                "no build was triggered for this revision."
        METADATA_FILTER -> "Skipped: PR metadata out of scope" to
            "PR #$prNumber did not satisfy this BuildType's title/body or label filter; " +
                "no build was triggered for this revision."
    }
}
