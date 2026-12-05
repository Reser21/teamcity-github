package io.github.dlachouette.teamcity.github.report

import io.github.dlachouette.teamcity.github.api.CheckRunConclusion
import io.github.dlachouette.teamcity.github.api.CheckRunRequest
import io.github.dlachouette.teamcity.github.api.CheckRunStatus
import io.github.dlachouette.teamcity.github.api.RepoCoords
import io.github.dlachouette.teamcity.github.testsupport.LoggerBootstrap
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path

class DraftCheckRunReporterTest {
    init { LoggerBootstrap.install() }

    @Test
    fun `standalone skip dedup survives restart and is shared with reused success`(@TempDir tmp: Path) {
        val file = tmp.resolve("runs.tsv").toFile()
        val identity = identity()
        val skip = request(CheckRunConclusion.SKIPPED)
        val firstRegistry = OpenCheckRunRegistry(file).also { assertTrue(it.load()) }
        val first = StandaloneCheckRunDeduplicator(firstRegistry)

        assertTrue(first.enqueueOnce(identity, CheckRunPublicationKind.STANDALONE_SKIP, skip, "webhook/skipped/draft"))
        val stored = firstRegistry.snapshot().single()
        assertNull(stored.externalId, "standalone webhook rows do not have a safe external_id recovery key")
        assertEquals(CheckRunPublicationAction.PUBLISH, stored.publicationIntent?.action)

        val restartedRegistry = OpenCheckRunRegistry(file).also { assertTrue(it.load()) }
        val restarted = StandaloneCheckRunDeduplicator(restartedRegistry)
        val reused = request(CheckRunConclusion.SUCCESS)

        assertFalse(
            restarted.enqueueOnce(identity, CheckRunPublicationKind.STANDALONE_REUSE, reused, "webhook/reused-success"),
            "one standalone Check Run per BuildType and SHA is preserved across outcome kinds",
        )
        assertEquals(1, restartedRegistry.snapshot().size)
        assertEquals(CheckRunPublicationKind.STANDALONE_SKIP, restartedRegistry.snapshot().single().publicationKind)
    }

    @Test
    fun `uncertain standalone create keeps its durable dedup key after restart`(@TempDir tmp: Path) {
        val file = tmp.resolve("runs.tsv").toFile()
        val identity = identity()
        val registry = OpenCheckRunRegistry(file).also { assertTrue(it.load()) }
        val deduplicator = StandaloneCheckRunDeduplicator(registry)
        assertTrue(deduplicator.enqueueOnce(identity, CheckRunPublicationKind.STANDALONE_SKIP, request(CheckRunConclusion.SKIPPED), "webhook/skipped/draft"))
        val row = registry.snapshot().single()
        assertTrue(registry.save(row.copy(createPhase = CheckRunCreatePhase.UNCERTAIN, publicationIntent = null)))
        assertTrue(registry.flush())

        val restarted = OpenCheckRunRegistry(file).also { assertTrue(it.load()) }
        assertFalse(
            StandaloneCheckRunDeduplicator(restarted).enqueueOnce(
                identity, CheckRunPublicationKind.STANDALONE_SKIP, request(CheckRunConclusion.SKIPPED), "webhook/skipped/draft",
            ),
        )
        assertEquals(CheckRunCreatePhase.UNCERTAIN, restarted.snapshot().single().createPhase)
        assertNull(restarted.snapshot().single().publicationIntent)
    }

    @Test
    fun `explicit standalone rejection releases the key for a later webhook`(@TempDir tmp: Path) {
        val file = tmp.resolve("runs.tsv").toFile()
        val identity = identity()
        val registry = OpenCheckRunRegistry(file).also { assertTrue(it.load()) }
        val deduplicator = StandaloneCheckRunDeduplicator(registry)
        assertTrue(deduplicator.enqueueOnce(identity, CheckRunPublicationKind.STANDALONE_SKIP, request(CheckRunConclusion.SKIPPED), "webhook/skipped/draft"))
        val row = registry.snapshot().single()
        assertTrue(registry.save(row.copy(createPhase = CheckRunCreatePhase.REJECTED, publicationIntent = null)))
        assertTrue(registry.flush())

        assertTrue(deduplicator.enqueueOnce(identity, CheckRunPublicationKind.STANDALONE_SKIP, request(CheckRunConclusion.SKIPPED), "webhook/skipped/draft"))
        assertEquals(CheckRunCreatePhase.RESERVED, registry.snapshot().single().createPhase)
        assertEquals(CheckRunPublicationAction.PUBLISH, registry.snapshot().single().publicationIntent?.action)
    }

    @Test
    fun `retryable standalone rejection keeps its request and dedup key for worker retry`(@TempDir tmp: Path) {
        val file = tmp.resolve("runs.tsv").toFile()
        val identity = identity()
        val registry = OpenCheckRunRegistry(file).also { assertTrue(it.load()) }
        val deduplicator = StandaloneCheckRunDeduplicator(registry)
        assertTrue(deduplicator.enqueueOnce(identity, CheckRunPublicationKind.STANDALONE_SKIP, request(CheckRunConclusion.SKIPPED), "webhook/skipped/draft"))
        val row = registry.snapshot().single()
        assertTrue(registry.save(row.copy(createPhase = CheckRunCreatePhase.RETRYABLE, publicationIntent = row.publicationIntent!!.copy(attempts = 1))))
        assertTrue(registry.flush())

        val restarted = OpenCheckRunRegistry(file).also { assertTrue(it.load()) }
        assertFalse(
            StandaloneCheckRunDeduplicator(restarted).enqueueOnce(
                identity, CheckRunPublicationKind.STANDALONE_SKIP, request(CheckRunConclusion.SKIPPED), "webhook/skipped/draft",
            ),
        )
        assertEquals(CheckRunCreatePhase.RETRYABLE, restarted.snapshot().single().createPhase)
        assertEquals(CheckRunPublicationAction.PUBLISH, restarted.snapshot().single().publicationIntent?.action)
    }

    private fun identity() = CheckRunIdentity(
        promotionId = 99L,
        buildTypeExternalId = "build-type-7",
        repoSlug = "owner/repo",
        checkName = "Build Type",
        headSha = "sha123",
    )

    private fun request(conclusion: CheckRunConclusion) = CheckRunRequest(
        name = "Build Type",
        headSha = "sha123",
        status = CheckRunStatus.COMPLETED,
        conclusion = conclusion,
        outputTitle = "Build result",
        outputSummary = "Standalone webhook result",
    )
}
