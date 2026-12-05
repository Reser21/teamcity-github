package io.github.dlachouette.teamcity.github.report

/** The last local safety gate before a durable intent can reach GitHub. */
internal fun checkRunPublicationEligible(
    kind: CheckRunPublicationKind,
    identity: CheckRunIdentity,
    repoSlug: String,
    checkName: String,
    publishChecks: Boolean,
    standaloneSkipEnabled: Boolean,
    repoAllowed: Boolean,
    dryRun: Boolean,
): Boolean = publishChecks && repoSlug.isNotBlank() && repoSlug == identity.repoSlug &&
    checkName == identity.checkName &&
    (kind != CheckRunPublicationKind.STANDALONE_SKIP || standaloneSkipEnabled) &&
    repoAllowed && !dryRun
