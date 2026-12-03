package io.github.dlachouette.teamcity.github.report

import io.github.dlachouette.teamcity.github.api.CheckRunCreateResult
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test

class DraftCheckRunReporterTest {
    private val key = "sha123" to "build-type-7"

    @Test
    fun `accepted skip with a lost response stays deduplicated on webhook retry`() {
        val deduplicator = StandaloneCheckRunDeduplicator()
        val github = FakeGitHubClient(listOf(CheckRunCreateResult.Uncertain, CheckRunCreateResult.Created(42)))

        val first = deduplicator.postOnce(key, github::postSkippedRun)
        val duplicate = deduplicator.postOnce(key, github::postSkippedRun)

        assertEquals(CheckRunCreateResult.Uncertain, first)
        assertNull(duplicate)
        assertEquals(1, github.postAttempts)
        assertEquals(listOf(1001L), github.remoteCheckRunIds)
    }

    @Test
    fun `known retryable rejection releases the key for a later skip retry`() {
        val deduplicator = StandaloneCheckRunDeduplicator()
        val github = FakeGitHubClient(
            listOf(
                CheckRunCreateResult.Rejected(statusCode = 429, retryable = true),
                CheckRunCreateResult.Created(42),
            )
        )

        val first = deduplicator.postOnce(key, github::postSkippedRun)
        val retry = deduplicator.postOnce(key, github::postSkippedRun)

        assertEquals(CheckRunCreateResult.Rejected(statusCode = 429, retryable = true), first)
        assertEquals(CheckRunCreateResult.Created(42), retry)
        assertEquals(2, github.postAttempts)
        assertEquals(listOf(42L), github.remoteCheckRunIds)
    }

    private class FakeGitHubClient(private val responses: List<CheckRunCreateResult>) {
        var postAttempts = 0
            private set
        val remoteCheckRunIds = mutableListOf<Long>()

        fun postSkippedRun(): CheckRunCreateResult {
            postAttempts++
            val response = responses[postAttempts - 1]
            when (response) {
                is CheckRunCreateResult.Created -> remoteCheckRunIds += response.checkRunId
                CheckRunCreateResult.Uncertain -> remoteCheckRunIds += 1000L + postAttempts
                is CheckRunCreateResult.Rejected -> Unit
            }
            return response
        }
    }
}
