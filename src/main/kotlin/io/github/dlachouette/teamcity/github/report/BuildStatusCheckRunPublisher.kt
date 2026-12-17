package io.github.dlachouette.teamcity.github.report

import com.intellij.openapi.diagnostic.Logger
import io.github.dlachouette.teamcity.github.api.CheckRunAnnotation
import io.github.dlachouette.teamcity.github.api.CheckRunConclusion
import io.github.dlachouette.teamcity.github.api.CheckRunRequest
import io.github.dlachouette.teamcity.github.api.CheckRunStatus
import io.github.dlachouette.teamcity.github.api.GitHubClient
import io.github.dlachouette.teamcity.github.api.RepoCoords
import io.github.dlachouette.teamcity.github.api.TokenResolver
import io.github.dlachouette.teamcity.github.api.PrInfoCache
import io.github.dlachouette.teamcity.github.feature.AnnotationGate
import io.github.dlachouette.teamcity.github.feature.BridgeFeatureConfig
import io.github.dlachouette.teamcity.github.feature.BridgeFeatureReader
import io.github.dlachouette.teamcity.github.feature.BridgeProjectParams
import io.github.dlachouette.teamcity.github.feature.BridgeGate
import io.github.dlachouette.teamcity.github.feature.GateDecision
import io.github.dlachouette.teamcity.github.queue.ObsoleteBuildPolicy
import io.github.dlachouette.teamcity.github.queue.PassedBuildLookup
import io.github.dlachouette.teamcity.github.queue.QueueCleanupPolicy
import io.github.dlachouette.teamcity.github.feature.resolvesPrFromCommit
import jetbrains.buildServer.BuildProblemTypes
import jetbrains.buildServer.messages.Status
import jetbrains.buildServer.serverSide.BuildPromotion
import jetbrains.buildServer.serverSide.BuildPromotionManager
import jetbrains.buildServer.serverSide.BuildRevision
import jetbrains.buildServer.serverSide.BuildServerAdapter
import jetbrains.buildServer.serverSide.SBuild
import jetbrains.buildServer.serverSide.SBuildServer
import jetbrains.buildServer.serverSide.SBuildType
import jetbrains.buildServer.serverSide.ProjectManager
import jetbrains.buildServer.serverSide.ServerPaths
import jetbrains.buildServer.serverSide.SQueuedBuild
import jetbrains.buildServer.serverSide.SRunningBuild
import jetbrains.buildServer.serverSide.STestRun
import jetbrains.buildServer.serverSide.TimePoint
import jetbrains.buildServer.serverSide.artifacts.BuildArtifactsViewMode
import jetbrains.buildServer.serverSide.WebLinks
import jetbrains.buildServer.serverSide.executors.ExecutorServices
import jetbrains.buildServer.users.User
import java.io.File
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ScheduledFuture
import java.util.concurrent.TimeUnit

internal sealed interface BuildPromotionLookup {
    data class Found(val promotion: BuildPromotion) : BuildPromotionLookup
    data object Missing : BuildPromotionLookup
    data class Unavailable(val error: Exception) : BuildPromotionLookup
}

internal fun lookupBuildPromotion(lookup: () -> BuildPromotion?): BuildPromotionLookup =
    try {
        lookup()?.let { BuildPromotionLookup.Found(it) } ?: BuildPromotionLookup.Missing
    } catch (e: Exception) {
        BuildPromotionLookup.Unavailable(e)
    }

internal sealed interface PreparedPolicyOutcomeResult {
    data object NotPrepared : PreparedPolicyOutcomeResult
    data object Handled : PreparedPolicyOutcomeResult
    data class Continue(val entry: OpenCheckRunRegistry.Entry) : PreparedPolicyOutcomeResult
}

internal fun reconcilePreparedPolicyOutcome(
    entry: OpenCheckRunRegistry.Entry,
    lookup: BuildPromotionLookup,
    onUnavailable: (Exception) -> Unit,
    rollback: () -> Boolean,
    currentEntry: () -> OpenCheckRunRegistry.Entry?,
    buildMatches: (OpenCheckRunRegistry.Entry, SBuild) -> Boolean,
    publishAssociatedBuild: (OpenCheckRunRegistry.Entry, SBuild) -> Unit,
    commitOutcome: (OpenCheckRunRegistry.Entry, BuildPromotion?) -> Unit,
): PreparedPolicyOutcomeResult {
    val policyOutcome = entry.policyOutcome ?: return PreparedPolicyOutcomeResult.NotPrepared
    val promotion = when (lookup) {
        is BuildPromotionLookup.Found -> lookup.promotion
        BuildPromotionLookup.Missing -> null
        is BuildPromotionLookup.Unavailable -> {
            onUnavailable(lookup.error)
            return PreparedPolicyOutcomeResult.Handled
        }
    }

    if (!policyOutcome.committed) {
        val associated = promotion?.associatedBuild
        when {
            associated != null -> {
                if (!rollback()) return PreparedPolicyOutcomeResult.Handled
                val restored = currentEntry() ?: entry
                if (buildMatches(restored, associated)) publishAssociatedBuild(restored, associated)
                return PreparedPolicyOutcomeResult.Handled
            }
            promotion?.queuedBuild != null -> {
                if (!rollback()) return PreparedPolicyOutcomeResult.Handled
                return PreparedPolicyOutcomeResult.Continue(currentEntry() ?: entry)
            }
        }
    }

    val pending = currentEntry() ?: entry
    if (pending.policyOutcome != null) commitOutcome(pending, promotion)
    return PreparedPolicyOutcomeResult.Handled
}

// Publishes a Check Run to GitHub at every lifecycle transition for
// an opted-in PR build:
//   - buildTypeAddedToQueue   -> status=queued, "Queued"
//   - buildStarted            -> status=in_progress, "Building"
//   - buildInterrupted        -> status=completed, conclusion=cancelled
//   - buildFinished           -> status=completed, conclusion derived
//   - buildRemovedFromQueue   -> status=completed, conclusion=cancelled
//
// A durable promotion identity binds every event to the Check Run created for
// that promotion: queued -> in_progress -> completed.
//
// The "queued" publish is retried on a scheduler because the VCS
// revision (needed for head_sha) is resolved by a background task and
// is frequently not ready yet when buildTypeAddedToQueue fires.
//
// Personal builds are excluded at every one of those transitions — see
// `isPersonal`.
class BuildStatusCheckRunPublisher(
    buildServer: SBuildServer,
    private val tokenResolver: TokenResolver,
    private val gitHubClient: GitHubClient,
    private val webLinks: WebLinks,
    private val prInfoCache: PrInfoCache,
    private val gateContextResolver: io.github.dlachouette.teamcity.github.feature.GateContextResolver,
    private val serverSettings: io.github.dlachouette.teamcity.github.config.BridgeServerSettings,
    private val metrics: io.github.dlachouette.teamcity.github.web.BridgeMetrics,
    private val executorServices: ExecutorServices,
    private val buildPromotionManager: BuildPromotionManager,
    private val projectManager: ProjectManager,
    serverPaths: ServerPaths,
) : BuildServerAdapter() {

    // Rows left open on GitHub, reconciled against TeamCity — see
    // `reconcileOpenRows`. Loaded here rather than on `serverStartup`, which a
    // plugin uploaded to a running server never receives.
    private val openRows = OpenCheckRunRegistry(
        File(File(serverPaths.pluginDataDirectory, PLUGIN_DATA_DIR), OpenCheckRunRegistry.FILE_NAME),
    ).also { it.load() }
    private val lifecycle = CheckRunLifecycleCoordinator(openRows, gitHubClient)
    private val standaloneDeduplicator = StandaloneCheckRunDeduplicator(openRows)
    private val standalonePublicationProcessor = StandaloneCheckRunPublicationProcessor(openRows, gitHubClient, metrics)

    private val scheduled = mutableListOf<ScheduledFuture<*>>()

    // Promotions whose "Queued" post was withheld because the row already
    // shows a finished build of the same commit (`keepsFinishedRow`). Their
    // queue exit must not replace that row either. Entries leave on start or
    // on removal from the queue, both of which always fire.
    private val queuedRowWithheld: MutableSet<Long> = ConcurrentHashMap.newKeySet()

    private val publicationDispatcher = CheckRunPublicationDispatcher(
        registry = openRows,
        metrics = metrics,
        process = ::processPublication,
    )

    init {
        buildServer.addListener(this)
        publicationDispatcher.wake()
        val executor = executorServices.normalExecutorService
        scheduled += executor.scheduleWithFixedDelay(
            { runCatching { openRows.flush() } }, FLUSH_PERIOD_S, FLUSH_PERIOD_S, TimeUnit.SECONDS,
        )
        scheduled += executor.scheduleWithFixedDelay(
            {
                try {
                    reconcileOpenRows()
                } catch (e: Exception) {
                    LOG.warn("Reconciling open Check Runs failed: ${e.message}", e)
                }
            },
            RECONCILE_FIRST_DELAY_S, RECONCILE_PERIOD_S, TimeUnit.SECONDS,
        )
    }

    override fun serverShutdown() {
        scheduled.forEach { it.cancel(false) }
        publicationDispatcher.close()
        openRows.flush()
    }

    /** Persist webhook-only publication with its durable standalone dedup key. */
    fun enqueueStandaloneCheckRun(
        buildType: SBuildType,
        config: BridgeFeatureConfig,
        request: CheckRunRequest,
        kind: CheckRunPublicationKind,
        label: String,
    ): Boolean {
        if (kind == CheckRunPublicationKind.PROMOTION || !config.publishChecks || config.repo.slug.isBlank() ||
            request.headSha.isBlank() || request.name != checkRunName(buildType)
        ) return false
        if (!serverSettings.isRepoAllowed(config.repo.slug)) return false
        if (serverSettings.dryRun()) {
            LOG.info("[dry-run] would enqueue standalone $label Check Run for ${config.repo.slug}@${request.headSha}")
            return false
        }
        val identity = CheckRunIdentity(
            promotionId = 0L,
            buildTypeExternalId = buildType.externalId,
            repoSlug = config.repo.slug,
            checkName = request.name,
            headSha = request.headSha,
        )
        val queued = standaloneDeduplicator.enqueueOnce(identity, kind, request, label)
        if (queued) publicationDispatcher.wake()
        return queued
    }

    override fun buildTypeAddedToQueue(queuedBuild: SQueuedBuild) {
        if (isPersonal(queuedBuild.buildPromotion)) return
        try {
            attemptPublishQueued(queuedBuild, attempt = 1)
        } catch (e: Exception) {
            LOG.warn("Failed publishing queued Check Run for ${queuedBuild.buildType.externalId}: ${e.message}", e)
        }
    }

    override fun buildStarted(build: SRunningBuild) {
        queuedRowWithheld.remove(build.buildPromotion.id)
        if (isPersonal(build.buildPromotion)) return
        try {
            publishInProgress(build)
        } catch (e: Exception) {
            LOG.warn("Failed publishing in-progress Check Run for ${build.buildTypeExternalId} #${build.buildId}: ${e.message}", e)
        }
    }

    override fun buildFinished(build: SRunningBuild) {
        if (isPersonal(build.buildPromotion)) return
        try {
            publishCompleted(build, build.isInterrupted)
        } catch (e: Exception) {
            LOG.warn("Failed publishing completed Check Run for ${build.buildTypeExternalId} #${build.buildId}: ${e.message}", e)
        }
    }

    override fun buildInterrupted(build: SRunningBuild) {
        if (isPersonal(build.buildPromotion)) return
        try {
            publishCompleted(build, build.isInterrupted)
        } catch (e: Exception) {
            LOG.warn("Failed publishing cancelled Check Run for interrupted ${build.buildTypeExternalId} #${build.buildId}: ${e.message}", e)
        }
    }

    /** Remove a policy-filtered promotion only after its terminal result is durable. */
    fun removeQueuedPromotionWithSkippedOutcome(
        promotionId: Long,
        buildType: SBuildType,
        config: BridgeFeatureConfig,
        prNumber: Int,
        headSha: String,
        reason: SkipReason,
        headRef: String?,
        removeFromQueue: () -> Unit,
        removalVerified: () -> Boolean = { true },
    ): Boolean {
        val (title, summary) = reason.titleAndSummary(prNumber, headRef)
        val outcome = CheckRunPolicyOutcome(
            kind = PolicyOutcomeKind.FILTER_SKIP,
            conclusion = CheckRunConclusion.SKIPPED,
            outputTitle = title,
            outputSummary = summary,
            detailsUrl = safeUrl { webLinks.getConfigurationHomePageUrl(buildType) },
        )
        return removeQueuedPromotionWithOutcome(
            promotionId, buildType, config, headSha, outcome, "filtered skip", removeFromQueue, removalVerified,
        )
    }

    /** Remove an automatic duplicate only with the exact passed build that proved the reuse. */
    fun removeQueuedPromotionWithReusedSuccess(
        promotionId: Long,
        buildType: SBuildType,
        config: BridgeFeatureConfig,
        headSha: String,
        reusedBuild: SBuild,
        removeFromQueue: () -> Unit,
        removalVerified: () -> Boolean = { true },
    ): Boolean {
        val outcome = CheckRunPolicyOutcome(
            kind = PolicyOutcomeKind.REUSED_SUCCESS,
            conclusion = CheckRunConclusion.SUCCESS,
            outputTitle = "Build passed (reused #${reusedBuild.buildNumber})",
            outputSummary = "This commit already passed in build #${reusedBuild.buildNumber}; " +
                "the queued build was dropped instead of reproducing a known result.",
            detailsUrl = safeUrl { webLinks.getViewResultsUrl(reusedBuild) },
            verifiedBuildId = reusedBuild.buildId,
            verifiedBuildNumber = reusedBuild.buildNumber,
        )
        return removeQueuedPromotionWithOutcome(
            promotionId, buildType, config, headSha, outcome, "reused success", removeFromQueue, removalVerified,
        )
    }

    private fun removeQueuedPromotionWithOutcome(
        promotionId: Long,
        buildType: SBuildType,
        config: BridgeFeatureConfig,
        headSha: String,
        outcome: CheckRunPolicyOutcome,
        label: String,
        removeFromQueue: () -> Unit,
        removalVerified: () -> Boolean,
    ): Boolean {
        val publish = config.publishChecks && config.repo.slug.isNotBlank() &&
            (outcome.kind != PolicyOutcomeKind.FILTER_SKIP || config.prTriggerEnabled) &&
            serverSettings.isRepoAllowed(config.repo.slug) && !serverSettings.dryRun() && headSha.isNotBlank()
        if (!publish) {
            if (serverSettings.dryRun() && config.publishChecks && config.repo.slug.isNotBlank()) {
                LOG.info("[dry-run] would publish $label Check Run for ${config.repo.slug}@$headSha")
            }
            removeFromQueue()
            return true
        }

        val identity = CheckRunIdentity(
            promotionId = promotionId,
            buildTypeExternalId = buildType.externalId,
            repoSlug = config.repo.slug,
            checkName = checkRunName(buildType),
            headSha = headSha,
        )
        val removed = lifecycle.removeWithPolicyOutcomeDurable(
            identity = identity,
            outcome = outcome,
            repo = config.repo,
            label = "queue-removed/$label",
            removeFromQueue = removeFromQueue,
            removalVerified = removalVerified,
        )
        if (!removed) {
            LOG.warn(
                "Could not commit the $label Check Run outcome for promotion $promotionId; " +
                    "queue ownership or outcome changed, so no policy result was treated as authoritative",
            )
            return false
        }
        publicationDispatcher.wake()
        return true
    }

    // `buildRemovedFromQueue` fires for EVERY exit from the queue —
    // the SDK documents it as "started, deleted, optimized, etc.", so
    // a null user does NOT mean "cancelled", and a non-null associated
    // build does NOT always mean the build is running (a build that
    // "failed to start" on a failed snapshot dependency also leaves a
    // finished record). `publishQueueRemoved` sorts the cases out so the
    // "Queued" row always reaches a terminal state.
    //
    // The previous `if (user == null) return` guard was meant to skip
    // the build-started case, but it also swallowed system removals
    // such as a failed snapshot dependency — leaving their "Queued"
    // Check Run stuck forever on GitHub.
    override fun buildRemovedFromQueue(queuedBuild: SQueuedBuild, user: User?, comment: String) {
        if (isPersonal(queuedBuild.buildPromotion)) return
        try {
            publishQueueRemoved(queuedBuild, user, comment)
        } catch (e: Exception) {
            LOG.warn("Failed publishing Check Run for queue removal of ${queuedBuild.buildType.externalId}: ${e.message}", e)
        }
    }

    // A personal build verifies a patch that exists only in one developer's
    // working copy: its outcome describes that patch, not the commit GitHub
    // knows, so it must never speak for that commit — no "Queued", no
    // "Building", no conclusion, no PR comment.
    //
    // Before this guard a personal build reported like any other, and
    // triggering one by hand left a Check Run stuck on "Queued" on the PR
    // for good — the reported symptom. Keeping such a row up to date is not
    // the fix: the row must never be opened.
    //
    // Publication is the ONLY thing a personal build loses. It still resolves
    // its pull request and receives the PR parameters and the `pr-N` /
    // `draft`/`ready` tags (PrBuildEnricher, PrParameterProvider) — a
    // developer running a patch against a PR wants that context — and it is
    // outside queue dedup rather than subject to it.
    private fun isPersonal(promotion: BuildPromotion): Boolean {
        if (publishesFor(personal = promotion.isPersonal)) return false
        LOG.debug("Skipping Check Run publication for personal build of ${promotion.buildType?.externalId}")
        return true
    }

    // Publishes the "Queued" Check Run. At the instant buildTypeAddedToQueue
    // fires, TeamCity has often not finished collecting the VCS revisions for
    // the freshly-enqueued build (especially for builds we enqueue from a
    // webhook), so promotion.revisions is still empty and resolveContext
    // cannot resolve the head SHA. Giving up silently there left PR builds
    // with NO "Queued" row until they actually started — the reported bug.
    // Instead we retry a few times on TeamCity's shared scheduler until the
    // revision is resolved.
    //
    // A late "Queued" update would regress this promotion's Check Run after
    // its start or completion. Every attempt therefore aborts if the build has
    // meanwhile left the queue; the coordinator also enforces monotonic state.
    private fun attemptPublishQueued(queuedBuild: SQueuedBuild, attempt: Int) {
        val promotion = queuedBuild.buildPromotion

        // The build already started/finished — its own lifecycle events own
        // the row — or it left the queue with no running build (a removal
        // buildRemovedFromQueue handles). Either way, do not post a stale
        // "Queued" that would overwrite a more advanced state.
        if (promotion.associatedBuild != null) return
        if (promotion.queuedBuild == null) return

        val buildType = promotion.buildType ?: return
        // Not one of our builds (no bridge feature, or repo not allowed):
        // never retry — the revision will never make it "ours".
        val config = BridgeFeatureReader.read(buildType) ?: return
        if (!serverSettings.isRepoAllowed(config.repo.slug)) return

        val revisionReady = promotion.revisions.firstOrNull()?.revision?.isNotBlank() == true
        when (decideQueuedAction(revisionReady, attempt)) {
            QueuedAction.GIVE_UP -> {
                LOG.debug("Giving up queued Check Run for ${buildType.externalId} (${promotion.branch?.name}): " +
                    "no VCS revision resolved after $attempt attempts")
                return
            }
            QueuedAction.RETRY -> {
                LOG.debug("Deferring queued Check Run for ${buildType.externalId}; revisions not resolved yet " +
                    "(attempt $attempt/$MAX_QUEUED_ATTEMPTS)")
                executorServices.normalExecutorService.schedule(
                    Runnable {
                        try {
                            attemptPublishQueued(queuedBuild, attempt + 1)
                        } catch (e: Exception) {
                            LOG.warn("Deferred queued Check Run failed for ${buildType.externalId}: ${e.message}", e)
                        }
                    },
                    QUEUED_RETRY_DELAY_MS, TimeUnit.MILLISECONDS,
                )
                return
            }
            QueuedAction.PUBLISH -> Unit // fall through to publish below
        }

        val ctx = resolveContext(buildType, promotion.revisions) ?: return
        if (willBeRemovedFromQueue(queuedBuild, promotion, ctx)) {
            LOG.debug("Skipping queued Check Run for ${ctx.buildType.externalId}; the cleaner will own this row")
            return
        }
        val passed = passedOnCommit(promotion, ctx)
        if (keepsFinishedRow(inChain = promotion.numberOfDependedOnMe > 0, passedOnCommit = passed != null)) {
            if (queuedRowWithheld.size >= MAX_WITHHELD) queuedRowWithheld.clear()
            queuedRowWithheld += promotion.id
            LOG.info("Not posting Queued for ${ctx.buildType.externalId}@${ctx.headSha}: the chain should reuse " +
                "#${passed?.buildNumber}, whose row stays as it is")
            return
        }
        val estimate = estimateOf(queuedBuild)
        if (!post(ctx, promotion.id, queuedRequest(ctx, queuedBuild, estimate), "queued")) return
        // TeamCity computes estimates in the background, so at enqueue there is
        // often none yet. One follow-up says where the build stands; more
        // would be noise.
        if (!QueueEstimate.hasEstimate(estimate.startInSeconds, estimate.waitReason)) {
            executorServices.normalExecutorService.schedule(
                Runnable {
                    try {
                        refreshQueuedEstimate(queuedBuild, ctx)
                    } catch (e: Exception) {
                        LOG.debug("Queued estimate refresh failed for ${ctx.buildType.externalId}: ${e.message}")
                    }
                },
                QUEUED_ESTIMATE_DELAY_MS, TimeUnit.MILLISECONDS,
            )
        }
    }

    private data class Estimate(val position: Int?, val startInSeconds: Long?, val waitReason: String?)

    // Each part read on its own: an estimate is best effort, never a reason
    // not to post the row.
    private fun estimateOf(queuedBuild: SQueuedBuild): Estimate {
        val estimates = runCatching { queuedBuild.buildEstimates }.getOrNull()
        val start = runCatching {
            estimates?.timeInterval?.startPoint?.takeIf { it != TimePoint.NEVER }?.relativeSeconds
        }.getOrNull()
        val reason = runCatching { estimates?.waitReason?.description }.getOrNull()
        return Estimate(runCatching { queuedBuild.orderNumber }.getOrNull(), start, reason)
    }

    private fun queuedRequest(ctx: PrBuildContext, queuedBuild: SQueuedBuild, estimate: Estimate) = CheckRunRequest(
        name = checkRunName(ctx.buildType),
        headSha = ctx.headSha,
        status = CheckRunStatus.QUEUED,
        conclusion = null,
        outputTitle = "Queued",
        outputSummary = QueueEstimate.summary(estimate.position, estimate.startInSeconds, estimate.waitReason),
        detailsUrl = safeUrl { webLinks.getQueuedBuildUrl(queuedBuild) },
    )

    // The follow-up: only while the build is still waiting, and only when there
    // is now something to say. Same guards as the first publish — a late
    // "Queued" callback must never regress this promotion after it starts.
    private fun refreshQueuedEstimate(queuedBuild: SQueuedBuild, ctx: PrBuildContext) {
        val promotion = queuedBuild.buildPromotion
        if (promotion.associatedBuild != null || promotion.queuedBuild == null) return
        if (promotion.id in queuedRowWithheld) return
        val estimate = estimateOf(queuedBuild)
        if (!QueueEstimate.hasEstimate(estimate.startInSeconds, estimate.waitReason)) return
        post(ctx, promotion.id, queuedRequest(ctx, queuedBuild, estimate), "queued/estimate")
    }

    // True iff `DraftBuildQueueCleaner` is about to remove this queued build,
    // in which case the "Queued" row would race with the terminal row the
    // cleaner posts (Skipped, or the republished success). This asks the same
    // question the cleaner does — it is not a publication policy, which
    // depends on `publishChecks` alone.
    private fun willBeRemovedFromQueue(
        queuedBuild: SQueuedBuild,
        promotion: BuildPromotion,
        ctx: PrBuildContext,
    ): Boolean {
        val gate = gateContextResolver.resolve(promotion, ctx.config, queuedBuild.triggeredBy.isTriggeredByUser)
            ?: return false
        val decision = BridgeGate.decide(
            ctx.config, gate.branchName, gate.prNumber, gate.pr?.draft, gate.pr?.headRef, gate.trigger,
            gate.pr?.title.orEmpty(), gate.pr?.body.orEmpty(), gate.pr?.labels.orEmpty(),
        )
        return QueueCleanupPolicy.removes(decision, gate.trigger, serverSettings.queueCleanupEnabled())
    }

    // A finished, successful build of this configuration on this commit — the
    // build a chain's duplicate would be satisfied with. Null when there is
    // none, or when history cannot be read.
    private fun passedOnCommit(promotion: BuildPromotion, ctx: PrBuildContext) = try {
        PassedBuildLookup.find(ctx.buildType, ctx.headSha, promotion.associatedBuildId)
    } catch (e: Exception) {
        LOG.debug("Could not look up a passed build of ${ctx.buildType.externalId}@${ctx.headSha}: ${e.message}")
        null
    }

    private fun publishInProgress(build: SBuild) {
        val ctx = resolveContext(build.buildType, build.revisions) ?: return
        val request = CheckRunRequest(
            name = checkRunName(ctx.buildType),
            headSha = ctx.headSha,
            status = CheckRunStatus.IN_PROGRESS,
            conclusion = null,
            outputTitle = "Building",
            outputSummary = "TeamCity build #${build.buildNumber} is running.",
            detailsUrl = safeUrl { webLinks.getViewResultsUrl(build) },
            // From here on GitHub counts the elapsed time itself.
            startedAt = build.startDate?.time?.let { BuildTimeline.iso(it) },
        )
        post(ctx, build.buildPromotion.id, request, "in-progress")
    }

    // `interrupted`: `SRunningBuild.isInterrupted` at a lifecycle event; for a
    // build only found finished later (`reconcileOpenRows`), a non-null
    // `canceledInfo`. True when the row now carries the conclusion.
    private fun publishCompleted(
        build: SBuild,
        interrupted: Boolean,
        target: OpenCheckRunRegistry.Entry? = null,
        fromHistory: Boolean = false,
    ): Boolean {
        // A build that "failed to start" (e.g. a failed snapshot
        // dependency) may carry no revisions of its own; fall back to the
        // promotion's revisions (resolved at enqueue) so we still resolve
        // the head SHA and report it instead of leaving the row stuck.
        val revisions = build.revisions.ifEmpty { build.buildPromotion.revisions }
        val ctx = resolveContext(build.buildType, revisions) ?: return false
        if (target != null && !targetMatchesContext(target, ctx)) {
            LOG.warn("Cannot reconcile Check Run for promotion ${target.promotionId}: the associated build does not match its stored identity")
            return false
        }
        val failure = classifyFailure(build)
        val superseded = supersededOutcome(interrupted, build.canceledInfo?.comment)
        val mapping = superseded ?: refineForFailureCause(
            mapBuildOutcome(build.buildStatus, interrupted),
            failure,
            serverSettings.infraFailureNeutralEnabled(),
        )
        val tests = testOutcomeOf(build)
        val request = CheckRunRequest(
            name = checkRunName(ctx.buildType),
            headSha = ctx.headSha,
            status = CheckRunStatus.COMPLETED,
            conclusion = mapping.conclusion,
            outputTitle = titleWithTests(mapping.title, tests?.counts),
            // The summary is the highest place a Check Run lets us write: GitHub
            // renders its own header, then `output.title`, then this, then the
            // body. The timing therefore goes HERE to sit as close to the top as
            // the API allows — nothing can precede the title.
            outputSummary = truncateSummary(
                joinSections(
                    // First: whether the commit was even judged. A reviewer
                    // reading "failed" needs to know it was our CI, not them.
                    superseded?.let { SUPERSEDED_SUMMARY },
                    infrastructureNote(failure, mapping.conclusion),
                    timingBlock(build),
                    statusTextOf(build),
                ).orEmpty().ifBlank { mapping.title },
            ),
            detailsUrl = safeUrl { webLinks.getViewResultsUrl(build) },
            // Then, most-asked question first: why did it fail, what did the
            // tests say, what did it produce, and where to go for the rest.
            outputText = joinSections(
                // The test section, when there is one, says "12 failed (12 new)"
                // and names them: TeamCity's own "12 failed tests detected"
                // above it is the same sentence with less in it.
                failureDetails(build, testsReported = tests != null),
                tests?.let { TestReport.section(it.counts, it.failed) },
                artifactSection(build),
                teamCityLink(build),
            ),
            annotations = annotationsFor(build, ctx.config),
            startedAt = build.startDate?.time?.let { BuildTimeline.iso(it) },
            completedAt = BuildTimeline.iso(finishInstantOf(build)),
        )
        return post(
            ctx,
            target?.promotionId ?: build.buildPromotion.id,
            request,
            "completed (${mapping.conclusion.apiValue})",
            backfillOnly = target != null,
            origin = if (fromHistory) CheckRunPublicationOrigin.FALLBACK else CheckRunPublicationOrigin.LIFECYCLE,
        )
    }

    private fun publishQueueRemoved(queuedBuild: SQueuedBuild, user: User?, comment: String) {
        val promotion = queuedBuild.buildPromotion
        val associated = promotion.associatedBuild
        val associatedIsOwn = associated?.buildPromotion?.id == promotion.id
        val associatedIdentityMatches = if (associated != null && associated.isFinished && !associatedIsOwn) {
            val targetContext = resolveContext(promotion.buildType, promotion.revisions)
            val associatedRevisions = associated.revisions.ifEmpty { associated.buildPromotion.revisions }
            val associatedContext = resolveContext(associated.buildType, associatedRevisions)
            val targetIdentity = targetContext?.let { identityFor(promotion.id, it) }
            val associatedIdentity = associatedContext?.let { identityFor(associated.buildPromotion.id, it) }
            targetIdentity != null && associatedIdentity != null && targetIdentity.sameCheckDefinition(associatedIdentity)
        } else {
            false
        }
        val action = decideQueueRemoval(
            associatedPresent = associated != null,
            associatedFinished = associated?.isFinished == true,
            associatedIsOwn = associatedIsOwn,
            associatedIdentityMatches = associatedIdentityMatches,
            removedByUser = user != null,
            queuedRowWithheld = queuedRowWithheld.remove(promotion.id),
        )
        when (action) {
            QueueRemovalAction.LIFECYCLE_OWNS_ROW -> return
            QueueRemovalAction.WAIT_FOR_EQUIVALENT_BUILD -> {
                deferQueuedPromotion(promotion, "An equivalent build is still running.")
                return
            }
            QueueRemovalAction.DEFER_FOR_RECONCILIATION -> {
                deferQueuedPromotion(promotion, "TeamCity removed the queued promotion without an associated outcome.")
                return
            }
            else -> Unit
        }

        val ctx = resolveContext(promotion.buildType, promotion.revisions) ?: return

        when (action) {
            QueueRemovalAction.REPORT_OWN_OUTCOME, QueueRemovalAction.REPORT_EQUIVALENT_OUTCOME -> {
                val build = associated ?: return
                // OWN: this promotion's build is finished although it never ran to
                // completion normally — it "failed to start", typically because a
                // snapshot dependency failed. EQUIVALENT: queue optimization satisfied
                // this promotion with a build that had already finished. Our own
                // This promotion has its own Check Run, so report the equivalent
                // build's outcome on that run instead of reusing the old run id.
                // `isInterrupted` is SRunningBuild-only; on a finished SBuild a
                // non-null canceledInfo is the equivalent signal.
                val failure = classifyFailure(build)
                val mapping = refineForFailureCause(
                    mapBuildOutcome(build.buildStatus, build.canceledInfo != null),
                    failure,
                    serverSettings.infraFailureNeutralEnabled(),
                )
                val fallback = if (action == QueueRemovalAction.REPORT_OWN_OUTCOME) {
                    comment.takeIf { it.isNotBlank() }
                        ?: "Build did not run to completion (a snapshot dependency likely failed)."
                } else {
                    "Satisfied by the equivalent build #${build.buildNumber}."
                }
                val summary = joinSections(
                    infrastructureNote(failure, mapping.conclusion),
                    build.statusDescriptor.text.orEmpty().takeIf { it.isNotBlank() },
                ) ?: fallback
                val request = CheckRunRequest(
                    name = checkRunName(ctx.buildType),
                    headSha = ctx.headSha,
                    status = CheckRunStatus.COMPLETED,
                    conclusion = mapping.conclusion,
                    outputTitle = mapping.title,
                    outputSummary = truncateSummary(summary),
                    detailsUrl = safeUrl { webLinks.getViewResultsUrl(build) },
                )
                val label = if (action == QueueRemovalAction.REPORT_OWN_OUTCOME) "finished" else "equivalent"
                post(ctx, promotion.id, request, "queue-removed/$label (${mapping.conclusion.apiValue})")
            }
            QueueRemovalAction.REPORT_CANCELLED -> {
                // No associated build at all. A user removing a queued build is a
                // genuine cancellation — report it so the row does not stay stuck.
                val summary = comment.takeIf { it.isNotBlank() }
                    ?: "Build was cancelled before it started."
                val request = CheckRunRequest(
                    name = checkRunName(ctx.buildType),
                    headSha = ctx.headSha,
                    status = CheckRunStatus.COMPLETED,
                    conclusion = CheckRunConclusion.CANCELLED,
                    outputTitle = "Cancelled before start",
                    outputSummary = truncateSummary(summary),
                    detailsUrl = safeUrl { webLinks.getConfigurationHomePageUrl(ctx.buildType) },
                    completedAt = BuildTimeline.iso(System.currentTimeMillis()),
                )
                post(
                    ctx, promotion.id, request, "queue-removed/cancelled",
                    origin = CheckRunPublicationOrigin.QUEUE_CANCELLATION,
                )
            }
            QueueRemovalAction.KEEP_FINISHED_ROW ->
                // No "Queued" was posted for this duplicate, so the row still shows
                // the finished build of this commit; cancelling the duplicate does
                // not change what that commit's result is.
                LOG.debug("Queue exit of withheld ${ctx.buildType.externalId} (${promotion.branch?.name}); row left as it is")
            QueueRemovalAction.DEFER_FOR_RECONCILIATION,
            QueueRemovalAction.WAIT_FOR_EQUIVALENT_BUILD,
            QueueRemovalAction.LIFECYCLE_OWNS_ROW -> Unit
        }
    }

    // Give every promotion left open on GitHub the conclusion TeamCity now knows.
    //
    // An entry is reserved before the first create and kept locally after
    // completion for a bounded time. Its stable external_id also lets a late
    // duplicate callback recover the same remote run after local eviction. One
    // still open after `RECONCILE_GRACE_MS` missed its conclusion — the server
    // stopped, an event was missed, or the concluding patch failed — so the
    // sweep retries from TeamCity's current build state.
    //
    // Reconciliation resolves uncertain creates by exact external_id, and every
    // update targets the stored numeric run id. An old entry is concluded from
    // its own promotion identity rather than associated with a different run.
    private fun reconcileOpenRows() {
        val entries = openRows.promotionOpenEntries()
        if (entries.isEmpty()) return
        var queuedConclusions = 0
        entries.forEach { entry ->
            var currentEntry = entry
            val lookup = lookupBuildPromotion {
                buildPromotionManager.findPromotionById(entry.promotionId)
            }
            val promotion = (lookup as? BuildPromotionLookup.Found)?.promotion
            val policyIdentity = if (entry.policyOutcome != null) storedIdentity(entry) else null
            if (entry.policyOutcome != null && policyIdentity == null) {
                LOG.warn("Cannot recover policy outcome for promotion ${entry.promotionId}: its stored Check Run identity is incomplete")
                return@forEach
            }
            if (entry.policyOutcome != null) {
                when (val result = reconcilePreparedPolicyOutcome(
                    entry = entry,
                    lookup = lookup,
                    onUnavailable = { error ->
                        LOG.warn(
                            "Cannot reconcile Check Run for promotion ${entry.promotionId}: TeamCity lookup failed; preserving its state for a later sweep",
                            error,
                        )
                    },
                    rollback = { lifecycle.rollbackPolicyOutcome(policyIdentity!!) },
                    currentEntry = { openRows.entry(entry.promotionId) },
                    buildMatches = { restored, associated ->
                        buildMatchesCheckIdentity(restored, associated).also { matches ->
                            if (!matches) {
                                LOG.warn("Prepared policy outcome for promotion ${entry.promotionId} was cancelled because its associated build has a different Check Run identity")
                            }
                        }
                    },
                    publishAssociatedBuild = { restored, associated ->
                        if (associated.isFinished) publishCompleted(associated, associated.canceledInfo != null, restored)
                        else publishInProgress(associated)
                    },
                    commitOutcome = { pending, _ ->
                        val repo = repoFromSlug(pending.repoSlug)
                        if (repo == null) {
                            LOG.warn("Cannot recover policy outcome for promotion ${entry.promotionId}: its stored repository is incomplete")
                        } else if (lifecycle.commitPolicyOutcomeDurable(
                                policyIdentity!!, repo, "policy-outcome/reconciliation",
                            )
                        ) {
                            publicationDispatcher.wake()
                        }
                    },
                )) {
                    PreparedPolicyOutcomeResult.NotPrepared -> Unit
                    PreparedPolicyOutcomeResult.Handled -> return@forEach
                    is PreparedPolicyOutcomeResult.Continue -> currentEntry = result.entry
                }
            } else if (lookup is BuildPromotionLookup.Unavailable) {
                LOG.warn(
                    "Cannot reconcile Check Run for promotion ${entry.promotionId}: TeamCity lookup failed; preserving its state for a later sweep",
                    lookup.error,
                )
                return@forEach
            }
            val associated = promotion?.associatedBuild
            val action = decideReconcile(
                ageMs = System.currentTimeMillis() - entry.openedAt,
                stillQueued = promotion?.queuedBuild != null,
                associatedPresent = associated != null,
                associatedFinished = associated?.isFinished == true,
            )
            val buildType = promotion?.buildType ?: projectManager.findBuildTypeByExternalId(entry.buildTypeExternalId)

            if (currentEntry.checkRunId == null && buildType != null) {
                val config = BridgeFeatureReader.read(buildType)?.takeIf { it.publishChecks }
                val ctx = config?.takeIf { serverSettings.isRepoAllowed(it.repo.slug) }
                    ?.let { contextFor(buildType, it, currentEntry.headSha) }
                if (ctx != null) {
                    val queuedBuild = promotion?.queuedBuild
                    if (shouldResumeQueuedReservation(currentEntry, action, queuedBuild != null, associated != null)) {
                        // Resume only from the current queue snapshot. The worker
                        // rechecks the full identity and resolves credentials later.
                        post(
                            ctx,
                            currentEntry.promotionId,
                            queuedRequest(ctx, queuedBuild!!, estimateOf(queuedBuild)),
                            "reconciled/queued",
                        )
                    } else if (lifecycle.enqueueRecovery(identityFor(currentEntry.promotionId, ctx))) {
                        publicationDispatcher.wake()
                    }
                }
            }
            val done = when (action) {
                ReconcileAction.WAIT -> false
                ReconcileAction.EXPIRE -> {
                    LOG.info("Concluding stale Check Run of ${entry.buildTypeExternalId}@${entry.headSha}")
                    when {
                        associated?.isFinished == true -> publishCompleted(associated, associated.canceledInfo != null, currentEntry)
                        buildType != null -> concludeWithoutBuild(buildType, currentEntry)
                        else -> lifecycle.abandon(currentEntry.promotionId)
                    }
                }
                ReconcileAction.PUBLISH_BUILD -> {
                    val finishedBuild = associated!!
                    if (buildMatchesCheckIdentity(currentEntry, finishedBuild)) {
                        publishCompleted(finishedBuild, finishedBuild.canceledInfo != null, currentEntry)
                    } else {
                        LOG.warn("Associated build for promotion ${currentEntry.promotionId} does not match its stored Check Run identity; reconciling from matching history instead")
                        buildType != null && concludeWithoutBuild(buildType, currentEntry)
                    }
                }
                ReconcileAction.PUBLISH_LATEST_ON_COMMIT -> buildType != null && concludeWithoutBuild(buildType, currentEntry)
            }
            if (done) queuedConclusions++
        }
        if (queuedConclusions > 0) LOG.info("Queued $queuedConclusions durable Check Run conclusion(s) for publication")
        openRows.flush()
    }

    // The promotion is gone, or left the queue with no build behind it, and
    // the event saying so was missed. The row then shows the newest finished
    // build of that configuration on that commit — which may well be what
    // replaced this promotion — and only when there is none, a cancellation.
    private fun concludeWithoutBuild(buildType: SBuildType, entry: OpenCheckRunRegistry.Entry): Boolean {
        val headSha = entry.headSha
        val latest = try {
            buildType.history.asSequence()
                .take(PassedBuildLookup.HISTORY_SCAN_DEPTH)
                .firstOrNull { !it.buildPromotion.isPersonal && it.revisions.any { r -> r.revision == headSha } }
        } catch (e: Exception) {
            null
        }
        if (latest != null) {
            return publishCompleted(
                latest, latest.canceledInfo != null, entry,
                fromHistory = latest.buildPromotion.id != entry.promotionId,
            )
        }
        val config = BridgeFeatureReader.read(buildType)?.takeIf { it.publishChecks }
            ?: return lifecycle.abandon(entry.promotionId)
        if (!serverSettings.isRepoAllowed(config.repo.slug)) return lifecycle.abandon(entry.promotionId)
        val ctx = contextFor(buildType, config, headSha) ?: return false
        if (!targetMatchesContext(entry, ctx)) {
            LOG.warn("Cannot reconcile vanished Check Run for promotion ${entry.promotionId}: its current build configuration no longer matches the stored identity")
            return false
        }
        val request = CheckRunRequest(
            name = checkRunName(buildType),
            headSha = headSha,
            status = CheckRunStatus.COMPLETED,
            conclusion = CheckRunConclusion.CANCELLED,
            outputTitle = "Build no longer in TeamCity",
            outputSummary = "TeamCity has no build left for this commit (it was removed while the bridge was not " +
                "listening). Re-run the check to build it again.",
            detailsUrl = safeUrl { webLinks.getConfigurationHomePageUrl(buildType) },
        )
        return post(ctx, entry.promotionId, request, "reconciled/vanished", origin = CheckRunPublicationOrigin.FALLBACK)
    }

    private fun post(
        ctx: PrBuildContext,
        promotionId: Long,
        request: CheckRunRequest,
        label: String,
        backfillOnly: Boolean = false,
        origin: CheckRunPublicationOrigin = CheckRunPublicationOrigin.LIFECYCLE,
    ): Boolean {
        if (serverSettings.dryRun()) {
            LOG.info("[dry-run] would publish $label Check Run for ${ctx.repo.slug}@${ctx.headSha}")
            return false
        }
        val ok = lifecycle.enqueuePublication(identityFor(promotionId, ctx), ctx.repo, request, label, backfillOnly, origin)
        if (!ok) {
            metrics.inc(io.github.dlachouette.teamcity.github.web.BridgeMetrics.CHECK_RUNS_FAILED)
            LOG.warn("Could not durably queue Check Run publication ($label) for ${ctx.repo.slug}@${ctx.headSha}")
        } else {
            publicationDispatcher.wake()
            LOG.info("Queued durable $label Check Run publication for ${ctx.repo.slug}@${ctx.headSha}")
        }
        return ok
    }

    private fun processPublication(entry: OpenCheckRunRegistry.Entry): CheckRunPublicationAttempt {
        val current = openRows.entry(entry.promotionId) ?: return CheckRunPublicationAttempt.BLOCKED
        val initialIntent = current.publicationIntent ?: return CheckRunPublicationAttempt.ACKNOWLEDGED
        val identity = storedIdentity(current) ?: return CheckRunPublicationAttempt.BLOCKED
        if (current.publicationKind == CheckRunPublicationKind.PROMOTION) {
            when (val lookup = lookupBuildPromotion { buildPromotionManager.findPromotionById(identity.promotionId) }) {
                is BuildPromotionLookup.Found -> {
                    val promotion = lookup.promotion
                    if (promotion.isPersonal) {
                        lifecycle.discardPublication(identity)
                        LOG.warn("Discarded Check Run publication for personal promotion ${identity.promotionId}")
                        return CheckRunPublicationAttempt.BLOCKED
                    }
                    if (promotion.buildType?.externalId != identity.buildTypeExternalId) {
                        LOG.warn("Held Check Run publication for promotion ${identity.promotionId}: its BuildType identity changed")
                        return CheckRunPublicationAttempt.BLOCKED
                    }
                    val observedSha = promotion.revisions.firstOrNull()?.revision?.takeIf { it.isNotBlank() }
                    if (observedSha != null && observedSha != identity.headSha) {
                        LOG.warn("Held Check Run publication for promotion ${identity.promotionId}: its revision no longer matches the stored identity")
                        return CheckRunPublicationAttempt.BLOCKED
                    }
                }
                BuildPromotionLookup.Missing -> Unit // the saved identity remains authoritative after queue removal
                is BuildPromotionLookup.Unavailable -> {
                    LOG.debug(
                        "Could not re-read promotion ${identity.promotionId} before Check Run publication: ${lookup.error.message}",
                    )
                    return CheckRunPublicationAttempt.BLOCKED
                }
            }
        }

        val buildType = projectManager.findBuildTypeByExternalId(identity.buildTypeExternalId)
            ?: return CheckRunPublicationAttempt.BLOCKED
        val config = BridgeFeatureReader.read(buildType) ?: return CheckRunPublicationAttempt.BLOCKED
        if (!publicationEligible(current.publicationKind, identity, buildType, config)) {
            if (serverSettings.dryRun()) LOG.info("[dry-run] holding durable Check Run publication ${initialIntent.label} for ${identity.repoSlug}@${identity.headSha}")
            return CheckRunPublicationAttempt.BLOCKED
        }

        val access = try {
            tokenResolver.resolveAccessToken(buildType.project, config.connectionId, config.repo)
        } catch (e: Exception) {
            LOG.warn("Could not resolve GitHub credentials in the Check Run worker for ${identity.repoSlug}: ${e.message}", e)
            null
        } ?: return CheckRunPublicationAttempt.RETRYABLE_FAILURE

        // Settings and identity may change while a token is being minted. Read
        // them again immediately before the first GitHub Check Run operation.
        val latest = openRows.entry(identity.promotionId) ?: return CheckRunPublicationAttempt.BLOCKED
        if (!identity.matches(latest) || latest.publicationKind != current.publicationKind || latest.publicationIntent == null) {
            return CheckRunPublicationAttempt.BLOCKED
        }
        val latestConfig = BridgeFeatureReader.read(buildType) ?: return CheckRunPublicationAttempt.BLOCKED
        if (latestConfig.connectionId != config.connectionId ||
            !publicationEligible(latest.publicationKind, identity, buildType, latestConfig)
        ) return CheckRunPublicationAttempt.BLOCKED

        if (latest.publicationKind != CheckRunPublicationKind.PROMOTION) {
            return standalonePublicationProcessor.process(latest, identity, latestConfig.repo, access.token, access.apiBase)
        }

        val result = lifecycle.processPublication(identity, access.token, latestConfig.repo, access.apiBase)
        when (result) {
            CheckRunPublicationAttempt.ACKNOWLEDGED -> {
                if (initialIntent.action == CheckRunPublicationAction.PUBLISH) {
                    metrics.inc(io.github.dlachouette.teamcity.github.web.BridgeMetrics.CHECK_RUNS_POSTED)
                    LOG.info("Published ${initialIntent.label} Check Run for ${identity.repoSlug}@${identity.headSha}")
                }
            }
            CheckRunPublicationAttempt.PERMANENT_REJECTION,
            CheckRunPublicationAttempt.RETRYABLE_FAILURE -> {
                metrics.inc(io.github.dlachouette.teamcity.github.web.BridgeMetrics.CHECK_RUNS_FAILED)
            }
            CheckRunPublicationAttempt.BLOCKED -> Unit
        }
        return result
    }

    private fun publicationEligible(
        kind: CheckRunPublicationKind,
        identity: CheckRunIdentity,
        buildType: SBuildType,
        config: BridgeFeatureConfig,
    ): Boolean = checkRunPublicationEligible(
        kind = kind,
        identity = identity,
        repoSlug = config.repo.slug,
        checkName = checkRunName(buildType),
        publishChecks = config.publishChecks,
        standaloneSkipEnabled = config.prTriggerEnabled,
        repoAllowed = serverSettings.isRepoAllowed(config.repo.slug),
        dryRun = serverSettings.dryRun(),
    )

    private fun identityFor(promotionId: Long, ctx: PrBuildContext) = CheckRunIdentity(
        promotionId = promotionId,
        buildTypeExternalId = ctx.buildType.externalId,
        repoSlug = ctx.repo.slug,
        checkName = checkRunName(ctx.buildType),
        headSha = ctx.headSha,
    )

    private fun storedIdentity(entry: OpenCheckRunRegistry.Entry): CheckRunIdentity? {
        val repoSlug = entry.repoSlug ?: return null
        val name = entry.checkName ?: return null
        return CheckRunIdentity(entry.promotionId, entry.buildTypeExternalId, repoSlug, name, entry.headSha)
    }

    private fun repoFromSlug(slug: String?): RepoCoords? {
        val parts = slug?.split('/', limit = 2) ?: return null
        if (parts.size != 2 || parts.any { it.isBlank() }) return null
        return RepoCoords(parts[0], parts[1])
    }

    private fun identityForPromotion(promotion: BuildPromotion): CheckRunIdentity? {
        val buildType = promotion.buildType ?: return null
        val config = BridgeFeatureReader.read(buildType)?.takeIf { it.publishChecks } ?: return null
        val headSha = promotion.revisions.firstOrNull()?.revision?.takeIf { it.isNotBlank() } ?: return null
        return CheckRunIdentity(
            promotionId = promotion.id,
            buildTypeExternalId = buildType.externalId,
            repoSlug = config.repo.slug,
            checkName = checkRunName(buildType),
            headSha = headSha,
        )
    }

    /** Keep removal pending until reconciliation can report an observed outcome. */
    private fun deferQueuedPromotion(
        promotion: BuildPromotion,
        reason: String,
    ) {
        val ctx = resolveContext(promotion.buildType, promotion.revisions)
        val identity = ctx?.let { identityFor(promotion.id, it) } ?: identityForPromotion(promotion)
        if (identity == null) {
            LOG.warn("Cannot defer removed queued Check Run for promotion ${promotion.id}: its identity is not available; no conclusion was published")
            return
        }
        if (!lifecycle.deferUntilOutcome(identity)) {
            LOG.warn("Could not persist deferred Check Run outcome for promotion ${promotion.id}; no conclusion was published")
            return
        }
        LOG.info("Deferred Check Run for promotion ${promotion.id} until TeamCity records its outcome: $reason")
    }

    private fun targetMatchesContext(entry: OpenCheckRunRegistry.Entry, ctx: PrBuildContext): Boolean =
        entry.repoSlug == ctx.repo.slug &&
            entry.checkName == checkRunName(ctx.buildType) &&
            entry.headSha == ctx.headSha &&
            entry.buildTypeExternalId == ctx.buildType.externalId

    private fun buildMatchesCheckIdentity(entry: OpenCheckRunRegistry.Entry, build: SBuild): Boolean {
        val revisions = build.revisions.ifEmpty { build.buildPromotion.revisions }
        val context = resolveContext(build.buildType, revisions) ?: return false
        return targetMatchesContext(entry, context)
    }

    private fun resolveContext(buildType: SBuildType?, revisions: List<BuildRevision>): PrBuildContext? {
        if (buildType == null) return null
        val config = BridgeFeatureReader.read(buildType) ?: return null
        // Publication depends on this flag and on nothing else — not on what
        // started the build, not on the ref.
        if (!config.publishChecks) return null
        if (!serverSettings.isRepoAllowed(config.repo.slug)) return null

        val headSha = revisions.firstOrNull()?.revision?.takeIf { it.isNotBlank() } ?: return null
        return contextFor(buildType, config, headSha)
    }

    private fun contextFor(buildType: SBuildType, config: BridgeFeatureConfig, headSha: String): PrBuildContext? {
        return PrBuildContext(
            repo = config.repo,
            buildType = buildType,
            config = config,
            headSha = headSha,
        )
    }

    private data class PrBuildContext(
        val repo: RepoCoords,
        val buildType: SBuildType,
        val config: BridgeFeatureConfig,
        val headSha: String,
    )

    private data class TestOutcome(val counts: TestCounts, val failed: List<FailedTestRun>)

    // The build's test outcome, or null when the feature is off, the build ran
    // no test at all, or TeamCity could not produce the statistics.
    //
    // `shortStatistics` is the cheap read: the counts plus the failing runs,
    // without materialising every passed test of a 10 000-test suite. The
    // failing list it returns already excludes muted tests, which is what we
    // want — a muted failure is a deliberate exception, reported as a count
    // and not as a failure someone should chase.
    private fun testOutcomeOf(build: SBuild): TestOutcome? {
        if (!serverSettings.checkRunTestStatsEnabled()) return null
        val stats = try {
            build.shortStatistics
        } catch (e: Exception) {
            LOG.debug("Could not read test statistics of build ${build.buildId}: ${e.message}")
            return null
        }
        val counts = TestCounts(
            total = stats.allTestCount,
            passed = stats.passedTestCount,
            failed = stats.failedTestCount,
            ignored = stats.ignoredTestCount,
            muted = stats.mutedTestsCount,
            newFailed = stats.newFailedCount,
        )
        if (!counts.ran) return null
        val failed = try {
            // One page beyond what we list, so "…and N more" is honest without
            // walking a suite where everything failed.
            stats.failedTests.asSequence().take(TestReport.MAX_LISTED + 1).map { failedRunOf(it) }.toList()
        } catch (e: Exception) {
            LOG.debug("Could not read the failing tests of build ${build.buildId}: ${e.message}")
            emptyList()
        }
        return TestOutcome(counts, failed)
    }

    private fun failedRunOf(run: STestRun): FailedTestRun {
        val name = run.test.name.let { TestReport.displayName(it.asString, it.nameWithoutSuite, it.suite) }
        return FailedTestRun(
            name = name,
            newFailure = run.isNewFailure,
            durationMillis = run.duration.toLong(),
            // Where it broke, for a failure this build did not introduce: it
            // tells a reviewer "not you" in one glance.
            firstFailedInBuildNumber = try {
                run.firstFailed?.buildNumber
            } catch (e: Exception) {
                null
            },
            failureText = try {
                failureTextOf(run, name)
            } catch (e: Exception) {
                null
            },
        )
    }

    // The most informative failure text TeamCity has for this run, or null when
    // it has none.
    //
    // `shortStacktrace` is the right answer for a runner that produces one
    // (JUnit, NUnit, pytest…). An importer that does not — CTest, a hand-rolled
    // XML report — leaves both it and `statusText` at a bare "Failure", and the
    // actual output of the test lives only in `fullText`. So the cheap reads
    // come first and `fullText` is paid for only when they said nothing: it
    // materialises the whole output of the test, which for a chatty test is
    // not small.
    private fun failureTextOf(run: STestRun, name: String): String? {
        val info = run.failureInfo
        sequenceOf(info?.shortStacktrace, info?.stacktraceMessage, run.statusText).forEach { candidate ->
            TestReport.informativeFailure(candidate, name)?.let { return it }
        }
        return TestReport.informativeFailure(run.fullText, name)
    }

    // "Ran 7m 12s on `agent-3`, after 4m queued (3m waiting for its
    // dependencies, 1m for a free agent)." — null when the feature is off or
    // the build never started.
    // TeamCity's own one-line verdict ("Tests passed: 5", "Exit code 1"), when
    // it says something the title does not.
    //
    // At `buildFinished` the status descriptor has NOT been recomputed yet —
    // same lag as the null `finishDate` — so it still reads "Running", which is
    // how a finished, green Check Run ended up summarised as "Running". A stale
    // running text is dropped rather than published: the title already carries
    // the verdict, so nothing is lost.
    private fun statusTextOf(build: SBuild): String? = try {
        build.statusDescriptor.text?.takeIf { isInformativeStatusText(it) }
    } catch (e: Exception) {
        null
    }

    private fun timingBlock(build: SBuild): String? {
        if (!serverSettings.checkRunTimingsEnabled()) return null
        val timings = BuildTimeline.compute(
            queuedAt = build.queuedDate?.time,
            startedAt = build.startDate?.time,
            finishedAt = finishInstantOf(build),
            lastDependencyFinishedAt = lastDependencyFinish(build.buildPromotion),
            agentWaitHintMillis = agentWaitHint(build),
            hasDependencies = hasDependencies(build.buildPromotion),
        ) ?: return null
        // No heading: in the summary, right under the title, the three lines are
        // the first thing on the row and need no label.
        return BuildTimeline.describeBlock(timings, agentNameOf(build))
    }

    // Where to go for everything a Check Run cannot hold: the log, the tests
    // tab, the changes. `details_url` already points here, but that link lives
    // in GitHub's chrome and gets missed — a link in the body is one the reader
    // actually sees.
    private fun teamCityLink(build: SBuild): String? {
        val url = safeUrl { webLinks.getViewResultsUrl(build) } ?: return null
        return "[Build #${build.buildNumber} in TeamCity]($url)"
    }

    private fun hasDependencies(promotion: BuildPromotion): Boolean = try {
        promotion.dependencies.isNotEmpty()
    } catch (e: Exception) {
        false
    }

    // How much of the queue time TeamCity itself attributes to there being no
    // free compatible agent — the only way to tell a real agent shortage from
    // the rest of the queue time (collecting changes, queue synchronisation,
    // the distribution process), which the dates cannot distinguish.
    //
    // TeamCity records the wait per reason as build statistic values, but the
    // open API declares NEITHER the key naming NOR the unit, so this matches
    // defensively and errs low: an unrecognised layout returns null and the
    // whole remainder becomes unattributed `misc`, reported as a wait with no
    // stated cause rather than as an agent shortage. The debug line lists the
    // keys the build actually carries, which is what to look at on a live
    // server if the agent share never shows up.
    private fun agentWaitHint(build: SBuild): Long? {
        val values = try {
            build.statisticValues
        } catch (e: Exception) {
            LOG.debug("Could not read the statistic values of build ${build.buildId}: ${e.message}")
            return null
        }
        val waitReasons = values.filterKeys { it.contains("waitreason", ignoreCase = true) }
        if (waitReasons.isEmpty()) {
            LOG.debug("Build ${build.buildId} carries no queue wait-reason statistic; " +
                "keys present: ${values.keys.sorted()}")
            return null
        }
        val agentReasons = waitReasons.filterKeys { key -> AGENT_WAIT_MARKERS.any { key.contains(it, ignoreCase = true) } }
        if (agentReasons.isEmpty()) {
            LOG.debug("Build ${build.buildId} waited in the queue for reasons none of which names agent " +
                "availability: ${waitReasons.keys.sorted()}")
            return null
        }
        LOG.debug("Build ${build.buildId} agent-wait statistics: $agentReasons")
        return agentReasons.values.sumOf { it.toLong() }.takeIf { it > 0 }
    }

    // When the build stopped working.
    //
    // `finishDate` is NOT set yet on the build object handed to buildFinished —
    // TeamCity fills it while persisting the finished record, after the
    // listeners run. Reading it there yields null, which made every Check Run
    // report a run time of zero ("Ran <1s") no matter how long the build
    // actually took, and dropped `completed_at` from the payload.
    //
    // We are called from buildFinished/buildInterrupted, i.e. at the moment the
    // build stops, so "now" is that instant to within the callback's own
    // latency. `Build.getDuration()` is deliberately NOT used as the fallback:
    // it is expressed in seconds, and one wrong unit here would misreport every
    // build by a factor of a thousand.
    private fun finishInstantOf(build: SBuild): Long =
        build.finishDate?.time ?: System.currentTimeMillis()

    // The instant the LAST snapshot dependency finished, i.e. the moment this
    // build became eligible for an agent. Only DIRECT dependencies are read: a
    // transitive one necessarily finished before the direct one waiting on it,
    // so it cannot move the maximum.
    private fun lastDependencyFinish(promotion: BuildPromotion): Long? = try {
        promotion.dependencies.asSequence()
            .mapNotNull { it.dependOn.associatedBuild?.finishDate?.time }
            .maxOrNull()
    } catch (e: Exception) {
        LOG.debug("Could not read the dependencies of promotion ${promotion.id}: ${e.message}")
        null
    }

    private fun agentNameOf(build: SBuild): String? = try {
        if (build.isAgentLessBuild) null else build.agent.name.takeIf { it.isNotBlank() }
    } catch (e: Exception) {
        // A finished build whose agent is long gone: the duration still holds.
        null
    }

    // Is this build red because of the code, or because CI broke? Read from
    // the *types* of the build problems TeamCity already reported — the same
    // list `failureDetails` describes in the body. A build that reported no
    // problem, or whose problems cannot be read, classifies as CODE, i.e. the
    // conclusion it had before this existed.
    private fun classifyFailure(build: SBuild): FailureClassification {
        val types = try {
            build.failureReasons.map { it.type }
        } catch (e: Exception) {
            LOG.debug("Could not read failure reasons of build ${build.buildId} for classification: ${e.message}")
            return FailureClassification(FailureKind.CODE)
        }
        val classification = FailureClassifier.classify(types)
        if (classification.kind != FailureKind.CODE) {
            LOG.debug("Build ${build.buildId} failure classified as ${classification.kind} " +
                "(${classification.cause}) from problem types $types")
        }
        return classification
    }

    // Line-level annotations for the failing diagnostics, so the PR's diff
    // shows them where they happened. Empty for a build that reported no
    // problem, and for problems whose file is not in the checkout.
    private fun annotationsFor(build: SBuild, config: BridgeFeatureConfig): List<CheckRunAnnotation> {
        if (!annotationsAllowed(build, config)) return emptyList()
        val checkoutDir = try {
            build.parametersProvider.get(CHECKOUT_DIR_PARAM)
        } catch (e: Exception) {
            null
        }
        val descriptions = try {
            build.failureReasons.mapNotNull { it.description }
        } catch (e: Exception) {
            LOG.debug("Could not read failure reasons of build ${build.buildId} for annotations: ${e.message}")
            emptyList()
        }
        val fromProblems = BuildProblemAnnotations.parse(descriptions, checkoutDir)
        if (fromProblems.isNotEmpty()) return fromProblems
        return annotationsFromLog(build, checkoutDir)
    }

    // Three levels have a veto over writing on somebody's diff: the server, any
    // project in the chain, and the build configuration. `AnnotationGate` holds
    // the rule; this reads the chain.
    //
    // Own parameters, project by project from the root down — deliberately not
    // `project.parameters`, which resolves to the nearest definition and would
    // let a sub-project overrule the `no` of its parent.
    private fun annotationsAllowed(build: SBuild, config: BridgeFeatureConfig): Boolean {
        val chain = try {
            build.buildType?.project?.projectPath
                ?.map { it.ownParameters[BridgeProjectParams.ANNOTATIONS_ENABLED] }
                .orEmpty()
        } catch (e: Exception) {
            LOG.debug("Could not read the project chain of build ${build.buildId} for annotations: ${e.message}")
            emptyList()
        }
        return AnnotationGate.enabled(
            serverEnabled = serverSettings.checkRunAnnotationsEnabled(),
            projectChain = chain,
            feature = config.annotateDiff,
        )
    }

    // The fallback: read the failed build's log.
    //
    // A Command Line runner reports "Process exited with code 1" and nothing
    // else, so for a CMake/ninja build the diagnostics only ever exist in the
    // log — which is exactly the case this feature was supposed to serve.
    //
    // Only for a build that did not succeed (a green build has no diagnostic
    // worth pinning, and this is the expensive path), and the iterator is
    // consumed lazily so the read stops at the 50th annotation or the line
    // budget, whichever comes first.
    private fun annotationsFromLog(build: SBuild, checkoutDir: String?): List<CheckRunAnnotation> {
        if (!serverSettings.checkRunLogScanEnabled()) return emptyList()
        if (build.buildStatus.isSuccessful) return emptyList()
        return try {
            val messages = build.buildLog.messagesIterator
            val lines = sequence {
                while (messages.hasNext()) {
                    yield(messages.next()?.text.orEmpty())
                }
            }
            BuildProblemAnnotations.scan(lines, checkoutDir).also {
                if (it.isNotEmpty()) {
                    LOG.debug("Scanned the log of build ${build.buildId}: ${it.size} annotation(s)")
                }
            }
        } catch (e: Exception) {
            LOG.debug("Could not scan the log of build ${build.buildId} for annotations: ${e.message}")
            emptyList()
        }
    }

    // Artefact links, so a reviewer or a tester reaches the installer or the
    // package straight from the PR instead of hunting for the build in
    // TeamCity. Every link is a **direct download**, not the artifacts tab:
    // clicking it downloads the file.
    //
    // Top-level files only, capped, and skipped entirely when the build
    // produced nothing. When there are more files than the cap, a final link
    // to the artifacts tab covers the rest.
    private fun artifactSection(build: SBuild): String? {
        if (!serverSettings.artifactLinksEnabled()) return null
        val links = artifactLinks(build)
        if (links.isEmpty()) return null
        return buildString {
            append("### Artifacts\n\n")
            links.forEach { append("- [").append(it.name).append("](").append(it.url).append(")\n") }
            if (links.size == MAX_ARTIFACTS) {
                artifactsPageUrl(build)?.let { append("- [all artifacts…](").append(it).append(")\n") }
            }
        }
    }

    // Direct download links for the build's top-level artifact files.
    //
    // The root URL is read per project (`getRootUrlByProjectExternalId`), not
    // globally: TeamCity lets a project override it, and a link built from the
    // wrong host would 404 for exactly the people we are trying to help.
    internal fun artifactLinks(build: SBuild): List<ArtifactLink> {
        if (!build.isArtifactsExists) return emptyList()
        val projectId = build.buildType?.project?.externalId ?: return emptyList()
        val root = safeUrl { webLinks.getRootUrlByProjectExternalId(projectId) } ?: return emptyList()
        return topLevelArtifactNames(build).map { name ->
            ArtifactLink(name, artifactDownloadUrl(root, build, name))
        }
    }

    private fun artifactsPageUrl(build: SBuild): String? =
        if (!build.isArtifactsExists) null else safeUrl { webLinks.getViewArtifactsUrl(build) }

    private fun topLevelArtifactNames(build: SBuild): List<String> = try {
        build.getArtifacts(BuildArtifactsViewMode.VIEW_DEFAULT).rootArtifact.children
            .asSequence()
            .filterNot { it.isDirectory }
            .map { it.name }
            .take(MAX_ARTIFACTS)
            .toList()
    } catch (e: Exception) {
        LOG.debug("Could not list artifacts of build ${build.buildId}: ${e.message}")
        emptyList()
    }

    companion object {
        private val LOG = Logger.getInstance(BuildStatusCheckRunPublisher::class.java.name)

        // The VCS revision of a freshly-enqueued build is resolved by a
        // background task, so it may not be ready when buildTypeAddedToQueue
        // fires. Retry up to this many times, this far apart, before giving
        // up on the "Queued" Check Run (~a few seconds total). buildStarted
        // still posts "in_progress" regardless.
        const val MAX_QUEUED_ATTEMPTS: Int = 8
        const val QUEUED_RETRY_DELAY_MS: Long = 750L
        const val QUEUED_ESTIMATE_DELAY_MS: Long = 20_000L

        // The publication rule for personal builds, as a pure predicate:
        // they never report. Deliberately independent of `publishChecks`,
        // of the trigger and of the ref — a personal build is not a state
        // of the repository, so no GitHub row may describe it.
        fun publishesFor(personal: Boolean): Boolean = !personal

        // Pure decision for the "queued" publish, given whether the VCS
        // revision is resolved yet and which attempt this is. Testable
        // without TC SDK fixtures. Lifecycle aborts (build already started /
        // left the queue) and the "not our build" gate are handled by the
        // caller before this is reached.
        // Pure decision for a build leaving the queue (`buildRemovedFromQueue`
        // fires for every exit: started, optimized, cancelled, failed to start).
        //
        // `queuedRowWithheld`: no "Queued" was posted (`keepsFinishedRow`). A
        // system removal without an observed outcome stays pending for
        // reconciliation; skipped and neutral conclusions satisfy required checks.
        fun decideQueueRemoval(
            associatedPresent: Boolean,
            associatedFinished: Boolean,
            associatedIsOwn: Boolean,
            removedByUser: Boolean,
            associatedIdentityMatches: Boolean = false,
            queuedRowWithheld: Boolean = false,
        ): QueueRemovalAction = when {
            associatedPresent && !associatedFinished && associatedIsOwn -> QueueRemovalAction.LIFECYCLE_OWNS_ROW
            associatedPresent && !associatedFinished -> QueueRemovalAction.WAIT_FOR_EQUIVALENT_BUILD
            associatedPresent && associatedIsOwn -> QueueRemovalAction.REPORT_OWN_OUTCOME
            associatedPresent && associatedIdentityMatches -> QueueRemovalAction.REPORT_EQUIVALENT_OUTCOME
            associatedPresent -> QueueRemovalAction.DEFER_FOR_RECONCILIATION
            queuedRowWithheld -> QueueRemovalAction.KEEP_FINISHED_ROW
            removedByUser -> QueueRemovalAction.REPORT_CANCELLED
            else -> QueueRemovalAction.DEFER_FOR_RECONCILIATION
        }

        // Pure decision: withhold "Queued" for a chain promotion already
        // satisfied by a passed build; it will not run unless its lifecycle starts.
        //
        // Only for a promotion some other queued build depends on, when the
        // chain's reuse rule satisfies it with a finished build before it runs.
        // A standalone duplicate is going to run and gets its "Queued". If a
        // chain member does run after all, its `buildStarted` creates its own
        // Check Run for this promotion.
        fun keepsFinishedRow(inChain: Boolean, passedOnCommit: Boolean): Boolean = inChain && passedOnCommit

        // Pure decision for one open row (`reconcileOpenRows`). Order matters: a
        // row still young may have its conclusion in flight; a build still
        // queued or running will conclude it through its own events.
        fun decideReconcile(
            ageMs: Long,
            stillQueued: Boolean,
            associatedPresent: Boolean,
            associatedFinished: Boolean,
        ): ReconcileAction = when {
            associatedPresent && !associatedFinished -> ReconcileAction.WAIT
            ageMs > MAX_OPEN_AGE_MS -> ReconcileAction.EXPIRE
            ageMs < RECONCILE_GRACE_MS -> ReconcileAction.WAIT
            stillQueued -> ReconcileAction.WAIT
            associatedPresent && !associatedFinished -> ReconcileAction.WAIT
            associatedPresent -> ReconcileAction.PUBLISH_BUILD
            else -> ReconcileAction.PUBLISH_LATEST_ON_COMMIT
        }

        fun shouldResumeQueuedReservation(
            entry: OpenCheckRunRegistry.Entry,
            action: ReconcileAction,
            stillQueued: Boolean,
            associatedPresent: Boolean,
        ): Boolean = action == ReconcileAction.WAIT &&
            stillQueued &&
            !associatedPresent &&
            entry.checkRunId == null &&
            (entry.desiredStatus == null || entry.desiredStatus == CheckRunStatus.QUEUED) &&
            (entry.createPhase == CheckRunCreatePhase.RESERVED || entry.createPhase == CheckRunCreatePhase.RETRYABLE)

        const val PLUGIN_DATA_DIR: String = "teamcity-github-bridge"
        const val FLUSH_PERIOD_S: Long = 30
        // The first sweep waits for agents to reconnect after a restart, so a
        // build still running on one is seen as running.
        const val RECONCILE_FIRST_DELAY_S: Long = 180
        const val RECONCILE_PERIOD_S: Long = 600
        const val RECONCILE_GRACE_MS: Long = 5 * 60_000L
        const val MAX_OPEN_AGE_MS: Long = 7 * 24 * 3_600_000L

        // Bound on `queuedRowWithheld`, should queue-exit events ever be missed.
        const val MAX_WITHHELD: Int = 10_000

        fun decideQueuedAction(revisionReady: Boolean, attempt: Int): QueuedAction = when {
            revisionReady -> QueuedAction.PUBLISH
            attempt >= MAX_QUEUED_ATTEMPTS -> QueuedAction.GIVE_UP
            else -> QueuedAction.RETRY
        }

        // TeamCity's artifact download URL — the long-standing
        // `/repository/download/<btExternalId>/<buildId>:id/<path>` contract,
        // the same one artifact dependencies use. Not the artifacts *tab*: the
        // point is that clicking the link downloads the file.
        fun artifactDownloadUrl(rootUrl: String, build: SBuild, path: String): String =
            "${rootUrl.trimEnd('/')}/repository/download/" +
                "${build.buildTypeExternalId}/${build.buildId}:id/${encodeArtifactPath(path)}"

        // Percent-encode each segment, keeping the separators. `URLEncoder`
        // targets form bodies, so its `+` for a space must become `%20`.
        fun encodeArtifactPath(path: String): String =
            path.split('/').joinToString("/") { segment ->
                java.net.URLEncoder.encode(segment, java.nio.charset.StandardCharsets.UTF_8)
                    .replace("+", "%20")
            }

        // GitHub limits output.summary to 65535 characters. Truncate
        // conservatively to leave headroom for the ellipsis.
        const val SUMMARY_MAX: Int = 60_000

        // Cap how many failure reasons we list in the Check Run body.
        const val MAX_FAILURE_REASONS: Int = 30

        // Top-level artifact files listed in the completed Check Run.
        const val MAX_ARTIFACTS: Int = 10

        // TeamCity's own parameter for the agent-side checkout directory,
        // used to turn an absolute diagnostic path into a repo-relative one.
        private const val CHECKOUT_DIR_PARAM: String = "teamcity.build.checkoutDir"

        // GitHub caps output.title at 255 characters.
        const val TITLE_MAX: Int = 255

        // Is TeamCity's status text worth publishing on a FINISHED build? Not
        // when it is the running-state text the descriptor still carries at
        // `buildFinished` ("Running", "Running: step 2 of 5"): on a completed
        // Check Run that is simply wrong. Everything else — "Tests passed: 5",
        // "Exit code 1", a custom `##teamcity[buildStatus text=…]` — is exactly
        // what we want to relay, since carrying the real status text instead of
        // GitHub's canned wording is the point of this plugin.
        fun isInformativeStatusText(text: String): Boolean {
            val trimmed = text.trim()
            return trimmed.isNotEmpty() && !trimmed.startsWith("Running", ignoreCase = true)
        }

        // Fragments that identify a queue wait-reason statistic as "no agent
        // could take this build". TeamCity's own wording is of the shape "There
        // are no idle compatible agents which can run this build"; matching on
        // the words rather than on a full string keeps this working across
        // wordings and locales, and anything unmatched simply stays
        // unattributed.
        val AGENT_WAIT_MARKERS: List<String> = listOf("agent", "compatible")

        // "Build failed" + the test verdict = the single line GitHub shows in
        // the PR's merge box. Unchanged when the build ran no test, which is
        // most build configurations.
        fun titleWithTests(base: String, counts: TestCounts?): String {
            val suffix = counts?.let { TestReport.titleSuffix(it) } ?: return base
            return "$base — $suffix".take(TITLE_MAX)
        }

        fun truncateSummary(text: String): String =
            if (text.length <= SUMMARY_MAX) text
            else text.take(SUMMARY_MAX) + "\n\n... (truncated)"

        // Build a Markdown body listing the build's failure reasons, for
        // the Check Run `output.text`. Returns null when there are none
        // (passing builds), so the field is omitted. Each reason is a
        // BuildProblemData carrying a human-readable description.
        // Concatenate the optional Markdown sections of output.text.
        fun joinSections(vararg sections: String?): String? =
            sections.filterNot { it.isNullOrBlank() }.joinToString("\n").takeIf { it.isNotBlank() }

        fun failureDetails(build: SBuild, testsReported: Boolean = false): String? {
            val all = try {
                build.failureReasons
            } catch (e: Exception) {
                LOG.debug("Could not read failure reasons for build ${build.buildId}: ${e.message}")
                return null
            }
            // Drop the "N failed tests detected" problem when the test section
            // is going to say it properly, with the names. Kept when there is
            // no section (stats off or unreadable): then it is all we have.
            val reasons = if (testsReported) all.filterNot { it.type == BuildProblemTypes.TC_FAILED_TESTS_TYPE } else all
            if (reasons.isEmpty()) return null
            val body = buildString {
                append("### Failure details\n\n")
                reasons.take(MAX_FAILURE_REASONS).forEach { r ->
                    val desc = r.description?.takeIf { it.isNotBlank() } ?: r.type
                    append("- ").append(desc).append('\n')
                }
                if (reasons.size > MAX_FAILURE_REASONS) {
                    append("\n_…and ${reasons.size - MAX_FAILURE_REASONS} more (see the TeamCity build log)._")
                }
            }
            return truncateSummary(body)
        }

        // Pure mapping helper — testable without TC SDK fixtures.
        // Encodes the policy: warning is still successful in TC's
        // model (it does not fail the build by default), so we report
        // SUCCESS. Interrupted builds map to CANCELLED regardless of
        // the underlying status.
        // A build the bridge stopped because a push superseded it: `skipped`,
        // not the red `cancelled`. On the old commit nobody needs it, and in
        // a "push, look, push again" workflow a column of red rows reads like
        // failures to dismiss. The required checks of the pull request are on
        // the new head, so `skipped` here satisfies nothing it should not.
        // Recognised by the cancellation comment the bridge itself wrote
        // (`ObsoleteBuildPolicy.supersededComment`); anything else stays
        // `cancelled`.
        fun supersededOutcome(interrupted: Boolean, cancelComment: String?): BuildOutcomeMapping? {
            if (!interrupted) return null
            val sha = ObsoleteBuildPolicy.supersededBy(cancelComment) ?: return null
            return BuildOutcomeMapping(CheckRunConclusion.SKIPPED, "Superseded by $sha")
        }

        const val SUPERSEDED_SUMMARY: String =
            "A newer commit was pushed to the pull request, so this build was stopped: its result would not have been read."

        fun mapBuildOutcome(status: Status, isInterrupted: Boolean): BuildOutcomeMapping {
            if (isInterrupted) {
                return BuildOutcomeMapping(CheckRunConclusion.CANCELLED, "Build cancelled")
            }
            return when {
                status.isSuccessful -> BuildOutcomeMapping(CheckRunConclusion.SUCCESS, "Build passed")
                status.isFailed -> BuildOutcomeMapping(CheckRunConclusion.FAILURE, "Build failed")
                else -> BuildOutcomeMapping(CheckRunConclusion.NEUTRAL, "Build status: ${status.text}")
            }
        }

        // Name the cause in the title, and — for an infrastructural failure —
        // decide whether it still blocks the merge.
        //
        // Only a FAILURE is refined: a build can report a problem and still be
        // green (that is what TeamCity's SNAPSHOT_DEPENDENCY_ERROR_BUILD_PROCEEDS
        // is for), and a cancelled build's conclusion is not up for debate.
        //
        // The title always states the cause, whatever `infraNeutral` says: what
        // broke is a fact, whether it should block a merge is a policy. GitHub
        // treats a required check concluding `neutral` as satisfied, so
        // `infraNeutral` really does unblock the merge — which is the point,
        // and why it is a checkbox.
        fun refineForFailureCause(
            mapping: BuildOutcomeMapping,
            failure: FailureClassification,
            infraNeutral: Boolean,
        ): BuildOutcomeMapping {
            if (mapping.conclusion != CheckRunConclusion.FAILURE) return mapping
            val cause = failure.cause
            return when (failure.kind) {
                FailureKind.CODE -> mapping
                FailureKind.INFRASTRUCTURE -> BuildOutcomeMapping(
                    conclusion = if (infraNeutral) CheckRunConclusion.NEUTRAL else CheckRunConclusion.FAILURE,
                    title = titled("Infrastructure failure", cause),
                )
                // Still red: the dependency may have failed on this PR's code.
                FailureKind.DEPENDENCY -> BuildOutcomeMapping(
                    conclusion = CheckRunConclusion.FAILURE,
                    title = titled("Build failed", cause),
                )
            }
        }

        private fun titled(base: String, cause: String?): String =
            (if (cause.isNullOrBlank()) base else "$base: $cause").take(TITLE_MAX)

        // The sentence a reviewer needs above everything else when the build
        // never really judged the commit. Null for a code failure — there the
        // title, the tests and the failure details already say it all — and
        // null for anything that is not a failure.
        fun infrastructureNote(failure: FailureClassification, conclusion: CheckRunConclusion): String? {
            if (!failure.infrastructural) return null
            if (conclusion != CheckRunConclusion.NEUTRAL && conclusion != CheckRunConclusion.FAILURE) return null
            val cause = failure.cause?.takeIf { it.isNotBlank() }?.let { " ($it)" }.orEmpty()
            val verdict =
                if (conclusion == CheckRunConclusion.NEUTRAL) "Reported as neutral, so it does not block the merge."
                // The default. Not phrased as "this server is configured to":
                // holding the merge until a human has looked is the ordinary
                // behaviour, not an unusual choice somebody made.
                else "Still reported as a failure, so the merge stays blocked until it is re-run."
            return "> **CI infrastructure failure, not a problem with the code.** The build could not " +
                "run to completion for a reason outside the repository$cause, so this commit has not " +
                "been verified — re-run the build. $verdict"
        }
    }
}

data class BuildOutcomeMapping(
    val conclusion: CheckRunConclusion,
    val title: String,
)

// What to do with a "queued" publish attempt whose build is still in the
// queue and belongs to us: post now, retry later, or give up.
enum class QueuedAction { PUBLISH, RETRY, GIVE_UP }

// What to do with a row left open on GitHub (`decideReconcile`).
enum class ReconcileAction { WAIT, PUBLISH_BUILD, PUBLISH_LATEST_ON_COMMIT, EXPIRE }

// What to do when a build leaves the queue: keep its own running lifecycle,
// wait for a verified equivalent outcome, report a finished matching build,
// report a user's cancellation, or reconcile a system removal without an outcome.
enum class QueueRemovalAction {
    LIFECYCLE_OWNS_ROW,
    WAIT_FOR_EQUIVALENT_BUILD,
    REPORT_OWN_OUTCOME,
    REPORT_EQUIVALENT_OUTCOME,
    REPORT_CANCELLED,
    KEEP_FINISHED_ROW,
    DEFER_FOR_RECONCILIATION,
}
