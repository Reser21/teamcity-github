package io.github.dlachouette.teamcity.github.api

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import com.intellij.openapi.diagnostic.Logger
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpTimeoutException
import java.net.http.HttpResponse as JdkHttpResponse
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.time.Instant
import java.util.Locale
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

internal interface HttpExchange {
    @Throws(InterruptedException::class, ExecutionException::class, TimeoutException::class)
    fun await(timeoutNanos: Long): HttpResponse

    fun cancel()
}

internal fun interface HttpTransport {
    fun start(request: HttpRequest): HttpExchange
}

open class GitHubClient {

    // GitHub REST API version pinned on every request via the
    // `X-GitHub-Api-Version` header. A `var` so the server-settings
    // layer can override the compiled-in default at runtime.
    var apiVersion: String = DEFAULT_API_VERSION

    // HTTP resilience knobs, pushed from BridgeServerSettings at startup.
    // maxAttempts=1 means "no retry". Retries cover transport failures,
    // 5xx, and rate-limit exhaustion (403/429 with remaining=0).
    var maxAttempts: Int = DEFAULT_MAX_ATTEMPTS
    var baseDelayMs: Long = DEFAULT_BASE_DELAY_MS

    // Injectable so tests never actually sleep.
    var sleeper: (Long) -> Unit = { ms -> if (ms > 0) Thread.sleep(ms) }

    // Injectable at the exchange boundary so timeout and cancellation behavior
    // can be verified without opening a network connection.
    internal var httpTransport: HttpTransport = DEFAULT_HTTP_TRANSPORT

    open fun getPr(
        accessToken: String,
        repo: RepoCoords,
        number: Int,
        apiBase: String = DEFAULT_API_BASE,
    ): PrInfo? {
        val resp = request("GET", "$apiBase/repos/${repo.slug}/pulls/$number", accessToken)
            ?: return null
        return if (resp.isSuccess) {
            parsePrInfo(resp.body)
        } else {
            LOG.warn("GitHub returned ${resp.code} for ${repo.slug}#$number")
            null
        }
    }

    // Where two refs diverged: `merge_base_commit.sha` from
    // `GET /compare/{base}...{head}`.
    //
    // This is the commit a "what did this pull request change" diff has to be
    // taken against. The base branch's current head is **not** it: everything
    // that landed on the base since the branch started would show up as part of
    // the change. A diff-scoped analysis given the wrong base analyses other
    // people's commits.
    //
    // One call, and the response is large (it carries the commit list and the
    // file list), so the caller is expected to cache the answer — `PrInfoCache`
    // does, alongside the pull request it belongs to.
    open fun compare(
        accessToken: String,
        repo: RepoCoords,
        base: String,
        head: String,
        apiBase: String = DEFAULT_API_BASE,
    ): CompareInfo? {
        if (base.isBlank() || head.isBlank()) return null
        val resp = request("GET", "$apiBase/repos/${repo.slug}/compare/$base...$head", accessToken)
            ?: return null
        if (!resp.isSuccess) {
            LOG.warn("GET compare $base...$head returned ${resp.code} for ${repo.slug}")
            return null
        }
        return parseCompare(resp.body)
    }

    open fun createCheckRun(
        accessToken: String,
        repo: RepoCoords,
        request: CheckRunRequest,
        apiBase: String = DEFAULT_API_BASE,
    ): CheckRunCreateResult {
        val resp = request(
            "POST",
            "$apiBase/repos/${repo.slug}/check-runs",
            accessToken,
            encodeCheckRunCreatePayload(request),
            // A lifecycle create can be looked up by external_id after an
            // uncertain response. Retrying any create POST after a lost
            // response could create another Check Run if GitHub accepted it.
            retryAmbiguousFailures = false,
        ) ?: return CheckRunCreateResult.Uncertain
        if (resp.isSuccess) {
            val id = runCatching { MAPPER.readTree(resp.body).path("id").asLong(-1) }.getOrDefault(-1)
            if (id > 0) return CheckRunCreateResult.Created(id)
            LOG.warn("GitHub Check Run POST succeeded without a parseable id for ${repo.slug}@${request.headSha}")
            return CheckRunCreateResult.Uncertain
        }
        LOG.warn("GitHub Check Run POST returned ${resp.code} for ${repo.slug}@${request.headSha}")
        return when {
            resp.code in 500..599 -> CheckRunCreateResult.Uncertain
            isRateLimitResponse(resp) -> CheckRunCreateResult.Rejected(resp.code, retryable = true)
            resp.code == 401 || resp.code == 403 -> CheckRunCreateResult.Rejected(resp.code, retryable = true)
            else -> CheckRunCreateResult.Rejected(resp.code, retryable = false)
        }
    }

    open fun updateCheckRun(
        accessToken: String,
        repo: RepoCoords,
        checkRunId: Long,
        request: CheckRunRequest,
        apiBase: String = DEFAULT_API_BASE,
    ): CheckRunUpdateResult {
        val resp = request(
            "PATCH",
            "$apiBase/repos/${repo.slug}/check-runs/$checkRunId",
            accessToken,
            encodeCheckRunUpdatePayload(request),
            // Check Run annotations are appended by GitHub. A PATCH retried
            // after a lost response could append every annotation twice; the
            // caller verifies the run status before retrying an uncertain one.
            retryAmbiguousFailures = false,
        ) ?: return CheckRunUpdateResult.Uncertain
        if (resp.isSuccess) return CheckRunUpdateResult.Accepted
        LOG.warn("GitHub Check Run PATCH returned ${resp.code} for ${repo.slug}#$checkRunId")
        return if (resp.code in 500..599) CheckRunUpdateResult.Uncertain
        else CheckRunUpdateResult.Rejected(resp.code)
    }

    open fun findCheckRunByExternalId(
        accessToken: String,
        repo: RepoCoords,
        headSha: String,
        checkName: String,
        externalId: String,
        apiBase: String = DEFAULT_API_BASE,
    ): CheckRunLookup {
        val matching = mutableListOf<CheckRunSummary>()
        var complete = false
        for (page in 1..MAX_CHECK_RUN_LOOKUP_PAGES) {
            val url = "$apiBase/repos/${repo.slug}/commits/$headSha/check-runs" +
                "?check_name=${encodeQueryParameter(checkName)}&filter=all&per_page=100&page=$page"
            val resp = request("GET", url, accessToken) ?: return CheckRunLookup.Unavailable
            if (!resp.isSuccess) {
                LOG.warn("GitHub Check Run lookup returned ${resp.code} for ${repo.slug}@$headSha")
                return CheckRunLookup.Unavailable
            }
            val parsed = parseCheckRunPage(resp.body, externalId, checkName, headSha)
                ?: return CheckRunLookup.Unavailable
            matching += parsed.runs
            if (parsed.totalCount <= page * 100) {
                complete = true
                break
            }
        }
        if (!complete) return CheckRunLookup.Unavailable
        return when (matching.size) {
            0 -> CheckRunLookup.NotFound
            1 -> CheckRunLookup.Found(matching.single())
            else -> CheckRunLookup.Ambiguous
        }
    }

    open fun getCheckRun(
        accessToken: String,
        repo: RepoCoords,
        checkRunId: Long,
        apiBase: String = DEFAULT_API_BASE,
    ): CheckRunSummary? {
        val resp = request("GET", "$apiBase/repos/${repo.slug}/check-runs/$checkRunId", accessToken)
            ?: return null
        if (!resp.isSuccess) {
            LOG.warn("GitHub Check Run GET returned ${resp.code} for ${repo.slug}#$checkRunId")
            return null
        }
        return parseCheckRun(resp.body)
    }

    // GET /repos/{slug}/pulls/{n}/files -> the paths changed by the PR.
    // Paginated (100/page); capped at MAX_PR_FILES_PAGES so a huge PR
    // can't make us page forever. Used for monorepo path filtering.
    open fun listPrFiles(
        accessToken: String,
        repo: RepoCoords,
        number: Int,
        apiBase: String = DEFAULT_API_BASE,
    ): List<String> {
        val files = mutableListOf<String>()
        var page = 1
        while (page <= MAX_PR_FILES_PAGES) {
            val resp = request("GET", "$apiBase/repos/${repo.slug}/pulls/$number/files?per_page=100&page=$page", accessToken)
                ?: break
            if (!resp.isSuccess) {
                LOG.warn("GET pulls/$number/files returned ${resp.code} for ${repo.slug}: ${resp.body}")
                break
            }
            val names = parsePrFileNames(resp.body)
            files += names
            if (names.size < 100) break
            page++
        }
        return files
    }

    // GET /repos/{slug}/commits/{sha}/pulls -> every pull request whose
    // branch contains this commit (open and closed alike, newest first).
    // Used to attach a build launched on a plain branch ref (not a
    // `pull/N` ref) to the pull request that branch belongs to, so such
    // builds still get PR parameters, tags and the summary comment.
    // Callers filter the result via `PrInfoCache.selectForCommit`.
    open fun listPrsForCommit(
        accessToken: String,
        repo: RepoCoords,
        sha: String,
        apiBase: String = DEFAULT_API_BASE,
    ): List<PrInfo> {
        val resp = request("GET", "$apiBase/repos/${repo.slug}/commits/$sha/pulls?per_page=100", accessToken)
            ?: return emptyList()
        return if (resp.isSuccess) {
            parsePrList(resp.body)
        } else {
            LOG.warn("GET commits/$sha/pulls returned ${resp.code} for ${repo.slug}: ${resp.body}")
            emptyList()
        }
    }

    // POST /repos/{slug}/issues/{n}/assignees — a pull request is an issue for
    // assignment. Needs the App's `issues: write` (or `pull_requests: write`).
    // GitHub answers 201 and silently drops a login that cannot be assigned.
    open fun addAssignee(
        accessToken: String,
        repo: RepoCoords,
        number: Int,
        login: String,
        apiBase: String = DEFAULT_API_BASE,
    ): Int? {
        val body = MAPPER.createObjectNode().apply { putArray("assignees").add(login) }.toString()
        val resp = request("POST", "$apiBase/repos/${repo.slug}/issues/$number/assignees", accessToken, body)
            ?: return null
        if (!resp.isSuccess) LOG.warn("POST issues/$number/assignees returned ${resp.code} for ${repo.slug}: ${resp.body}")
        return resp.code
    }

    // POST /repos/{slug}/issues/{n}/labels — adds, never replaces; a label the
    // repository does not have yet is created. Same permission as assignment.
    open fun addLabels(
        accessToken: String,
        repo: RepoCoords,
        number: Int,
        labels: Collection<String>,
        apiBase: String = DEFAULT_API_BASE,
    ): Int? {
        val body = MAPPER.createObjectNode().apply { putArray("labels").also { a -> labels.forEach { a.add(it) } } }.toString()
        val resp = request("POST", "$apiBase/repos/${repo.slug}/issues/$number/labels", accessToken, body)
            ?: return null
        if (!resp.isSuccess) LOG.warn("POST issues/$number/labels returned ${resp.code} for ${repo.slug}: ${resp.body}")
        return resp.code
    }

    // GET /orgs/{org}/teams/{team}/memberships/{login}: true for an active
    // member, false for a 404, null when GitHub cannot say (typically a 403:
    // the App lacks the organisation's `members: read`).
    open fun isTeamMember(
        accessToken: String,
        org: String,
        teamSlug: String,
        login: String,
        apiBase: String = DEFAULT_API_BASE,
    ): Boolean? {
        val url = "$apiBase/orgs/${encodePathSegment(org)}/teams/${encodePathSegment(teamSlug)}/memberships/${encodePathSegment(login)}"
        val resp = request("GET", url, accessToken) ?: return null
        return when {
            resp.isSuccess -> runCatching { MAPPER.readTree(resp.body).path("state").asText("") == "active" }.getOrDefault(false)
            resp.code == 404 -> false
            else -> {
                LOG.warn("GET team membership $org/$teamSlug returned ${resp.code}; the App may lack the organisation's 'members: read'")
                null
            }
        }
    }

    // ----- Branch protection (read-only, for the self-tests) -----

    // The branches a required check can gate: the default branch plus every
    // branch GitHub reports as protected (classic protection or a ruleset).
    // Null when the repository cannot be read at all.
    open fun listGatedBranches(
        accessToken: String,
        repo: RepoCoords,
        apiBase: String = DEFAULT_API_BASE,
    ): List<String>? {
        val repoResp = request("GET", "$apiBase/repos/${repo.slug}", accessToken) ?: return null
        if (!repoResp.isSuccess) {
            LOG.warn("GET repos/${repo.slug} returned ${repoResp.code}")
            return null
        }
        val default = parseDefaultBranch(repoResp.body)
        val protected = request("GET", "$apiBase/repos/${repo.slug}/branches?protected=true&per_page=100", accessToken)
            ?.takeIf { it.isSuccess }?.let { parseBranchNames(it.body) }.orEmpty()
        return (listOfNotNull(default) + protected).distinct()
    }

    // Check names a branch requires, from both places GitHub keeps them.
    //
    // Rulesets (`GET /rules/branches/{b}`) need only `metadata: read`. Classic
    // protection (`GET /branches/{b}/protection/required_status_checks`) needs
    // `administration: read`, which the App does not ask for by default: a 403
    // there leaves `classicReadable=false` rather than failing the lookup. A
    // 404 means "no such requirement", not an error.
    open fun requiredChecks(
        accessToken: String,
        repo: RepoCoords,
        branch: String,
        apiBase: String = DEFAULT_API_BASE,
    ): RequiredChecks {
        val b = encodePathSegment(branch)
        val names = linkedSetOf<String>()
        val classic = request("GET", "$apiBase/repos/${repo.slug}/branches/$b/protection/required_status_checks", accessToken)
        val classicReadable = when {
            classic == null -> false
            classic.isSuccess -> { names += parseClassicRequiredChecks(classic.body); true }
            classic.code == 404 -> true
            else -> false
        }
        val rules = request("GET", "$apiBase/repos/${repo.slug}/rules/branches/$b?per_page=100", accessToken)
        val rulesReadable = when {
            rules == null -> false
            rules.isSuccess -> { names += parseRulesetRequiredChecks(rules.body); true }
            rules.code == 404 -> true
            else -> false
        }
        return RequiredChecks(names, classicReadable, rulesReadable)
    }

    // ----- GitHub App management (manifest creation + verification) -----

    // POST /app-manifests/{code}/conversions — exchanges the temporary
    // code from the App-manifest creation flow for the new App's id,
    // slug, private key (PEM) and webhook secret. No auth: the one-time
    // code IS the credential. The code is valid for ~1 hour.
    open fun convertManifest(code: String, apiBase: String = DEFAULT_API_BASE): ManifestConversion? {
        val resp = request("POST", "$apiBase/app-manifests/$code/conversions", null) ?: return null
        return if (resp.isSuccess) parseManifestConversion(resp.body) else {
            LOG.warn("POST /app-manifests/$code/conversions returned ${resp.code}: ${resp.body}")
            null
        }
    }

    // GET /app — the authenticated App's own record (slug, permissions,
    // subscribed events). Authenticated with an App JWT.
    open fun getApp(jwt: String, apiBase: String = DEFAULT_API_BASE): AppInfo? {
        val resp = request("GET", "$apiBase/app", jwt) ?: return null
        return if (resp.isSuccess) parseApp(resp.body) else {
            LOG.warn("GET /app returned ${resp.code}: ${resp.body}")
            null
        }
    }

    // ----- App-level endpoints (used by AppTokenMinter) -----
    //
    // Both endpoints authenticate with a JWT signed by the App's
    // private key (not an installation token). The caller passes the
    // ready-made JWT string.

    // GET /app/installations -> list every installation of the App
    // (one per org/user the App is installed on).
    open fun listInstallations(jwt: String, apiBase: String = DEFAULT_API_BASE): List<InstallationInfo> {
        val resp = request("GET", "$apiBase/app/installations", jwt) ?: return emptyList()
        return if (resp.isSuccess) {
            parseInstallations(resp.body)
        } else {
            LOG.warn("GET /app/installations returned ${resp.code}: ${resp.body}")
            emptyList()
        }
    }

    // POST /app/installations/{id}/access_tokens -> mint a fresh ghs_*
    // installation token. Optional body restricts the token to a subset
    // of repos; we pass null to inherit the App's full installation
    // scope.
    open fun createInstallationToken(
        jwt: String,
        installationId: Long,
        apiBase: String = DEFAULT_API_BASE,
        repositoryNames: List<String>? = null,
    ): CreatedToken? {
        val body = if (repositoryNames.isNullOrEmpty()) {
            "{}"
        } else {
            val root = MAPPER.createObjectNode()
            val arr = root.putArray("repositories")
            repositoryNames.forEach { arr.add(it) }
            MAPPER.writeValueAsString(root)
        }
        val resp = request("POST", "$apiBase/app/installations/$installationId/access_tokens", jwt, body)
            ?: return null
        return if (resp.isSuccess) {
            parseCreatedToken(resp.body)
        } else {
            LOG.warn("POST /app/installations/$installationId/access_tokens returned ${resp.code}: ${resp.body}")
            null
        }
    }

    // Retry wrapper around executeOnce. Retries transport failures, 5xx,
    // and rate-limit exhaustion up to maxAttempts, with exponential
    // backoff that honours a Retry-After header when GitHub sends one.
    // Returns null only when every attempt failed at the transport layer.
    protected open fun request(
        method: String,
        urlSpec: String,
        token: String?,
        jsonBody: String? = null,
        retryAmbiguousFailures: Boolean = true,
    ): HttpResponse? {
        var attempt = 1
        while (true) {
            val resp = executeOnce(method, urlSpec, token, jsonBody)
            if (Thread.currentThread().isInterrupted || attempt >= maxAttempts || !isRetryable(resp, retryAmbiguousFailures)) return resp
            val delay = backoffMs(attempt, resp)
            val why = resp?.let { "HTTP ${it.code}" } ?: "transport error"
            LOG.warn("GitHub $method $urlSpec: $why (attempt $attempt/$maxAttempts); retrying in ${delay}ms")
            sleeper(delay)
            attempt++
        }
    }

    private fun isRetryable(resp: HttpResponse?, retryAmbiguousFailures: Boolean): Boolean {
        if (resp == null) return retryAmbiguousFailures // transport error (IOException etc.)
        if (resp.code in 500..599) return retryAmbiguousFailures
        // Primary/secondary rate limit: GitHub returns 403 or 429 with the
        // remaining budget at 0. A plain 403 (permissions) is NOT retried.
        if (resp.code == 429) return true // an explicit rejection; safe to retry
        if (resp.code == 403) {
            return resp.header("X-RateLimit-Remaining")?.trim() == "0" ||
                resp.header("Retry-After") != null
        }
        return false
    }

    private fun isRateLimitResponse(resp: HttpResponse): Boolean =
        resp.code == 429 || (resp.code == 403 &&
            (resp.header("X-RateLimit-Remaining")?.trim() == "0" || resp.header("Retry-After") != null))

    private fun backoffMs(attempt: Int, resp: HttpResponse?): Long {
        // Honour an explicit Retry-After (delta seconds) when present.
        resp?.header("Retry-After")?.trim()?.toLongOrNull()?.let {
            return (it * 1000L).coerceIn(0L, MAX_BACKOFF_MS)
        }
        // Otherwise exponential backoff: base * 2^(attempt-1), capped.
        return (baseDelayMs shl (attempt - 1)).coerceIn(0L, MAX_BACKOFF_MS)
    }

    // Single home for the JDK HttpClient request setup shared by every
    // endpoint: common auth/accept/version headers, fixed timeouts, optional
    // JSON body, and full response-body handling. Returns null only when the
    // call could not complete at the transport layer (IOException, timeout,
    // etc.) — an HTTP error response (4xx/5xx) still comes back as an
    // HttpResponse so the retry layer can inspect its status and headers.
    private fun executeOnce(
        method: String,
        urlSpec: String,
        token: String?,
        jsonBody: String? = null,
    ): HttpResponse? {
        try {
            val initialUri = URI.create(urlSpec)
            var requestUri = initialUri
            var redirectsFollowed = 0
            val visited = hashSetOf(initialUri.normalize())
            while (true) {
                val builder = HttpRequest.newBuilder(requestUri)
                    .timeout(Duration.ofMillis(READ_TIMEOUT_MS.toLong()))
                    .header("Accept", ACCEPT_HEADER)
                    .header("X-GitHub-Api-Version", apiVersion)
                if (token != null) builder.header("Authorization", "Bearer $token")
                val body = if (jsonBody == null) {
                    HttpRequest.BodyPublishers.noBody()
                } else {
                    builder.header("Content-Type", "application/json")
                    HttpRequest.BodyPublishers.ofString(jsonBody, StandardCharsets.UTF_8)
                }
                val request = builder.method(method, body).build()
                val deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(READ_TIMEOUT_MS.toLong())
                val exchange = httpTransport.start(request)
                val result = try {
                    val remainingNanos = deadlineNanos - System.nanoTime()
                    if (remainingNanos <= 0) throw TimeoutException("HTTP response deadline expired")
                    exchange.await(remainingNanos)
                } catch (e: TimeoutException) {
                    exchange.cancel()
                    throw e
                } catch (e: InterruptedException) {
                    exchange.cancel()
                    throw e
                }
                if (!method.equals("GET", ignoreCase = true) || result.code !in REDIRECT_STATUSES ||
                    redirectsFollowed >= MAX_SAME_ORIGIN_REDIRECTS
                ) {
                    return result
                }
                val location = result.header("Location") ?: return result
                val destination = runCatching { requestUri.resolve(location).normalize() }.getOrNull() ?: return result
                if (!sameOrigin(initialUri, destination) || destination.rawUserInfo != null || destination.rawFragment != null) {
                    return result
                }
                if (!visited.add(destination)) return result
                requestUri = destination
                redirectsFollowed++
            }
        } catch (e: TimeoutException) {
            LOG.warn("HTTP $method $urlSpec timed out waiting for the full response")
            return null
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            LOG.warn("HTTP $method $urlSpec was interrupted")
            return null
        } catch (e: Exception) {
            LOG.warn("HTTP $method $urlSpec failed: ${e.message}")
            return null
        }
    }

    companion object {
        private val LOG = Logger.getInstance(GitHubClient::class.java.name)
        private val MAPPER = ObjectMapper()

        const val DEFAULT_API_BASE: String = "https://api.github.com"
        const val DEFAULT_API_VERSION: String = "2022-11-28"
        const val ACCEPT_HEADER: String = "application/vnd.github+json"
        const val CONNECT_TIMEOUT_MS: Int = 5000
        const val READ_TIMEOUT_MS: Int = 10000
        internal const val MAX_SAME_ORIGIN_REDIRECTS: Int = 5
        private val REDIRECT_STATUSES = setOf(301, 302, 303, 307, 308)

        private val HTTP_CLIENT: HttpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofMillis(CONNECT_TIMEOUT_MS.toLong()))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build()

        private val DEFAULT_HTTP_TRANSPORT = HttpTransport { request ->
            val response = HTTP_CLIENT.sendAsync(request, JdkHttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8))
            object : HttpExchange {
                override fun await(timeoutNanos: Long): HttpResponse {
                    return try {
                        val completed = response.get(timeoutNanos, TimeUnit.NANOSECONDS)
                        HttpResponse(
                            code = completed.statusCode(),
                            body = completed.body(),
                            headers = completed.headers().map(),
                        )
                    } catch (e: ExecutionException) {
                        val cause = e.cause
                        if (cause is HttpTimeoutException) {
                            val timeout = TimeoutException("HTTP request timed out")
                            timeout.initCause(cause)
                            throw timeout
                        }
                        throw e
                    }
                }

                override fun cancel() {
                    response.cancel(true)
                }
            }
        }

        const val DEFAULT_MAX_ATTEMPTS: Int = 3
        const val DEFAULT_BASE_DELAY_MS: Long = 500L
        // Upper bound on any single backoff sleep, so a hostile Retry-After
        // can't park a build-server thread for minutes.
        const val MAX_BACKOFF_MS: Long = 30_000L

        // Cap pagination of the PR-files endpoint (100/page).
        const val MAX_PR_FILES_PAGES: Int = 10

        // Branch names may hold `/` (`Release/2026-06`); GitHub takes the
        // segment percent-encoded.
        fun encodePathSegment(segment: String): String =
            java.net.URLEncoder.encode(segment, Charsets.UTF_8).replace("+", "%20")

        // Public for testing — `default_branch` of a repository object.
        fun parseDefaultBranch(json: String): String? = try {
            MAPPER.readTree(json).path("default_branch").asText("").takeIf { it.isNotBlank() }
        } catch (e: Exception) {
            null
        }

        // Public for testing — `name` of each element of a branches array.
        fun parseBranchNames(json: String): List<String> = try {
            val node = MAPPER.readTree(json)
            if (!node.isArray) emptyList()
            else node.mapNotNull { it.path("name").asText("").takeIf { n -> n.isNotBlank() } }
        } catch (e: Exception) {
            emptyList()
        }

        // Public for testing — classic protection lists a name in `contexts`
        // (legacy) and/or `checks[].context`; both are honoured.
        fun parseClassicRequiredChecks(json: String): Set<String> = try {
            val node = MAPPER.readTree(json)
            (node.path("contexts").map { it.asText("") } + node.path("checks").map { it.path("context").asText("") })
                .filter { it.isNotBlank() }.toSet()
        } catch (e: Exception) {
            emptySet()
        }

        // Public for testing — the rules applying to a branch, from every
        // ruleset; only `required_status_checks` rules name checks.
        fun parseRulesetRequiredChecks(json: String): Set<String> = try {
            val node = MAPPER.readTree(json)
            if (!node.isArray) emptySet()
            else node.filter { it.path("type").asText("") == "required_status_checks" }
                .flatMap { rule -> rule.path("parameters").path("required_status_checks").map { it.path("context").asText("") } }
                .filter { it.isNotBlank() }.toSet()
        } catch (e: Exception) {
            emptySet()
        }

        // Public for testing — parses the `filename` of each element of
        // the pulls/{n}/files array.
        fun parsePrFileNames(json: String): List<String> {
            return try {
                val node = MAPPER.readTree(json)
                if (!node.isArray) return emptyList()
                node.mapNotNull { it.path("filename").asText("").takeIf { n -> n.isNotBlank() } }
            } catch (e: Exception) {
                LOG.warn("Failed parsing pulls/files response: ${e.message}")
                emptyList()
            }
        }

        // Convert the user-facing GitHub URL stored on a TC connection
        // (e.g. "https://github.com/", "https://github.acme.com/")
        // into the REST API base needed for /app/installations,
        // /repos/.../pulls etc.
        //
        // github.com -> api.github.com (separate API host).
        // Anything else (GHE) -> <host>/api/v3 on the same host.
        fun apiBaseFromGitHubUrl(gitHubUrl: String?): String {
            if (gitHubUrl.isNullOrBlank()) return DEFAULT_API_BASE
            val cleaned = gitHubUrl.trim().trimEnd('/')
            return try {
                val url = URI.create(cleaned).toURL()
                val host = url.host.lowercase()
                if (host == "github.com" || host == "api.github.com") {
                    DEFAULT_API_BASE
                } else {
                    val portPart = if (url.port > 0 && url.port != url.defaultPort) ":${url.port}" else ""
                    "${url.protocol}://${url.host}${portPart}/api/v3"
                }
            } catch (e: Exception) {
                DEFAULT_API_BASE
            }
        }

        // Public for testing — parses the array returned by
        // GET /app/installations.
        fun parseInstallations(json: String): List<InstallationInfo> {
            return try {
                val node = MAPPER.readTree(json)
                if (!node.isArray) return emptyList()
                node.mapNotNull { item ->
                    val id = item.path("id").asLong(-1L).takeIf { it >= 0L } ?: return@mapNotNull null
                    val owner = item.path("account").path("login").asText("").takeIf { it.isNotBlank() }
                        ?: return@mapNotNull null
                    val accountType = item.path("account").path("type").asText("")
                    InstallationInfo(id = id, accountLogin = owner, accountType = accountType)
                }
            } catch (e: Exception) {
                LOG.warn("Failed parsing /app/installations response: ${e.message}")
                emptyList()
            }
        }

        // Public for testing — parses the App-manifest conversion response.
        fun parseManifestConversion(json: String): ManifestConversion? {
            return try {
                val node = MAPPER.readTree(json)
                val id = node.path("id").asLong(-1L).takeIf { it >= 0L } ?: return null
                val pem = node.path("pem").asText("").takeIf { it.isNotBlank() } ?: return null
                ManifestConversion(
                    appId = id.toString(),
                    slug = node.path("slug").asText(""),
                    pem = pem,
                    webhookSecret = node.path("webhook_secret").asText("").takeIf { it.isNotBlank() },
                    htmlUrl = node.path("html_url").asText(""),
                )
            } catch (e: Exception) {
                LOG.warn("Failed parsing app-manifest conversion response: ${e.message}")
                null
            }
        }

        // Public for testing — parses GET /app (slug + permissions + events).
        fun parseApp(json: String): AppInfo? {
            return try {
                val node = MAPPER.readTree(json)
                val slug = node.path("slug").asText("").takeIf { it.isNotBlank() } ?: return null
                val perms = node.path("permissions").fields().asSequence()
                    .associate { (k, v) -> k to v.asText("") }
                val events = node.path("events").mapNotNull { it.asText("").takeIf { e -> e.isNotBlank() } }
                AppInfo(slug = slug, permissions = perms, events = events)
            } catch (e: Exception) {
                LOG.warn("Failed parsing GET /app response: ${e.message}")
                null
            }
        }

        // Public for testing — parses the object returned by
        // POST /app/installations/{id}/access_tokens.
        fun parseCreatedToken(json: String): CreatedToken? {
            return try {
                val node = MAPPER.readTree(json)
                val token = node.path("token").asText("").takeIf { it.isNotBlank() } ?: return null
                // Parse strictly. If GitHub omits/garbles `expires_at` we
                // surface that as a null expiry rather than fabricating one
                // hour off the wall clock — the caller (AppTokenMinter) owns
                // the conservative fallback against its injected clock.
                val expiresAt = node.path("expires_at").asText("").takeIf { it.isNotBlank() }?.let {
                    runCatching { Instant.parse(it) }.getOrNull()
                }
                CreatedToken(token = token, expiresAt = expiresAt)
            } catch (e: Exception) {
                LOG.warn("Failed parsing access_tokens response: ${e.message}")
                null
            }
        }

        fun parsePrInfo(json: String): PrInfo? {
            return try {
                val node = MAPPER.readTree(json)
                parsePrInfo(node)
            } catch (e: Exception) {
                LOG.warn("Failed to parse PR JSON: ${e.message}")
                null
            }
        }

        // Public for testing — parses an ARRAY of PR objects (the shape
        // returned by GET /commits/{sha}/pulls). Elements that don't parse
        // are dropped rather than failing the whole list.
        fun parsePrList(json: String): List<PrInfo> {
            return try {
                val node = MAPPER.readTree(json)
                if (!node.isArray) return emptyList()
                node.mapNotNull { parsePrInfo(it) }
            } catch (e: Exception) {
                LOG.warn("Failed parsing PR list response: ${e.message}")
                emptyList()
            }
        }

        fun parsePrInfo(node: JsonNode): PrInfo? {
            val number = node.path("number").asInt(-1).takeIf { it >= 0 } ?: return null
            val head = node.path("head")
            val base = node.path("base")
            return PrInfo(
                number = number,
                title = node.path("title").asText(""),
                author = node.path("user").path("login").asText(""),
                headRef = head.path("ref").asText(""),
                baseRef = base.path("ref").asText(""),
                headSha = head.path("sha").asText(""),
                draft = node.path("draft").asBoolean(false),
                state = node.path("state").asText("open"),
                body = node.path("body").asText(""),
                labels = node.path("labels").mapNotNull {
                    it.path("name").asText("").takeIf { n -> n.isNotBlank() }
                },
                headRepo = head.path("repo").path("full_name").asText(""),
                htmlUrl = node.path("html_url").asText(""),
                baseSha = base.path("sha").asText(""),
                // Absent from the objects in `GET /commits/{sha}/pulls` and from
                // some event payloads; 0 then, which the parameters render as an
                // empty string rather than a misleading "0".
                changedFiles = node.path("changed_files").asInt(0),
                additions = node.path("additions").asInt(0),
                deletions = node.path("deletions").asInt(0),
                commits = node.path("commits").asInt(0),
            )
        }

        // Public for testing — what a compare response tells us.
        //
        // `total_commits` is authoritative. The file **count** is not: GitHub caps
        // the `files` array at 300 entries and does not say whether it truncated,
        // so a size at the cap is treated as unknown rather than reported as 300.
        // A number that silently understates a big change is worse than no number.
        fun parseCompare(json: String): CompareInfo? {
          return try {
            val node = MAPPER.readTree(json)
            val mergeBase = node.path("merge_base_commit").path("sha").asText("")
                .takeIf { it.isNotBlank() } ?: return null
            val files = node.path("files")
            val fileCount = if (files.isArray && files.size() < COMPARE_FILES_CAP) files.size() else 0
            CompareInfo(
                mergeBaseSha = mergeBase,
                changedFiles = fileCount,
                commits = node.path("total_commits").asInt(0),
                // The names come in the same response. Whether the array was
                // truncated or not, what it holds is real — so the list is kept
                // even when the *count* had to be given up as unknown, and the
                // consumer says "at least these".
                files = if (files.isArray) files.mapNotNull {
                    it.path("filename").asText("").takeIf { n -> n.isNotBlank() }
                } else emptyList(),
                filesTruncated = files.isArray && files.size() >= COMPARE_FILES_CAP,
            )
          } catch (e: Exception) {
            LOG.warn("Failed parsing compare response: ${e.message}")
            null
          }
        }

        // GitHub's own limit on the `files` array of a compare response.
        const val COMPARE_FILES_CAP: Int = 300

        // GitHub's documented limits for output.annotations.
        const val MAX_ANNOTATIONS_PER_REQUEST: Int = 50
        private const val MAX_ANNOTATION_MESSAGE: Int = 64 * 1024
        private const val MAX_ANNOTATION_TITLE: Int = 255
        private const val MAX_CHECK_RUN_LOOKUP_PAGES: Int = 10

        private fun encodeQueryParameter(value: String): String =
            java.net.URLEncoder.encode(value, Charsets.UTF_8)

        private fun sameOrigin(first: URI, second: URI): Boolean {
            val firstScheme = first.scheme?.lowercase(Locale.ROOT) ?: return false
            val secondScheme = second.scheme?.lowercase(Locale.ROOT) ?: return false
            if (firstScheme !in setOf("http", "https") || secondScheme != firstScheme) return false
            val firstHost = first.host?.lowercase(Locale.ROOT) ?: return false
            val secondHost = second.host?.lowercase(Locale.ROOT) ?: return false
            return firstHost == secondHost && effectivePort(first) == effectivePort(second)
        }

        private fun effectivePort(uri: URI): Int = when {
            uri.port >= 0 -> uri.port
            uri.scheme.equals("http", ignoreCase = true) -> 80
            uri.scheme.equals("https", ignoreCase = true) -> 443
            else -> -1
        }

        private enum class CheckRunIdentityDisposition { UNRELATED, EXACT, UNRESOLVED }

        private fun parseCheckRunPage(
            json: String,
            externalId: String,
            checkName: String,
            headSha: String,
        ): CheckRunPage? {
            return try {
                val root = MAPPER.readTree(json)
                val totalCount = root.path("total_count").takeIf { it.canConvertToInt() }?.asInt() ?: return null
                val array = root.path("check_runs").takeIf { it.isArray } ?: return null
                val runs = mutableListOf<CheckRunSummary>()
                array.forEach { node ->
                    when (checkRunIdentityDisposition(node, externalId, checkName, headSha)) {
                        CheckRunIdentityDisposition.UNRELATED -> Unit
                        CheckRunIdentityDisposition.UNRESOLVED -> return null
                        CheckRunIdentityDisposition.EXACT -> runs += parseCheckRunNode(node) ?: return null
                    }
                }
                CheckRunPage(totalCount, runs)
            } catch (_: Exception) {
                null
            }
        }

        private fun checkRunIdentityDisposition(
            node: JsonNode,
            externalId: String,
            checkName: String,
            headSha: String,
        ): CheckRunIdentityDisposition {
            if (!node.isObject) return CheckRunIdentityDisposition.UNRESOLVED

            val externalIdNode = node.get("external_id")
            if (externalIdNode?.isTextual == true) {
                if (externalIdNode.asText() != externalId) return CheckRunIdentityDisposition.UNRELATED

                val nameNode = node.get("name")
                val headShaNode = node.get("head_sha")
                if (nameNode?.isTextual != true || headShaNode?.isTextual != true) {
                    return CheckRunIdentityDisposition.UNRESOLVED
                }
                return if (nameNode.asText() == checkName && headShaNode.asText() == headSha) {
                    CheckRunIdentityDisposition.EXACT
                } else {
                    // A reused correlation key with conflicting immutable identity
                    // cannot be treated as absence or as a safe match.
                    CheckRunIdentityDisposition.UNRESOLVED
                }
            }

            // GitHub permits external_id to be absent on other check runs. Such
            // a row cannot be the exact promotion, regardless of its status.
            if (externalIdNode == null || externalIdNode.isNull) return CheckRunIdentityDisposition.UNRELATED

            // A malformed correlation field could conceal a match. A readable
            // mismatch in another identity field rules that row out safely.
            val nameNode = node.get("name")
            if (nameNode?.isTextual == true && nameNode.asText() != checkName) {
                return CheckRunIdentityDisposition.UNRELATED
            }
            val headShaNode = node.get("head_sha")
            if (headShaNode?.isTextual == true && headShaNode.asText() != headSha) {
                return CheckRunIdentityDisposition.UNRELATED
            }
            return CheckRunIdentityDisposition.UNRESOLVED
        }

        private fun parseCheckRun(json: String): CheckRunSummary? = try {
            parseCheckRunNode(MAPPER.readTree(json))
        } catch (_: Exception) {
            null
        }

        private fun parseCheckRunNode(node: JsonNode): CheckRunSummary? {
            if (!node.isObject) return null
            val id = node.path("id").takeIf { it.canConvertToLong() }?.asLong()?.takeIf { it > 0 } ?: return null
            val name = node.path("name").takeIf { it.isTextual }?.asText() ?: return null
            val headSha = node.path("head_sha").takeIf { it.isTextual }?.asText() ?: return null
            // Existing Check Runs created outside this lifecycle may omit the
            // optional external_id. They are irrelevant to an exact lookup,
            // but must not make the entire paginated response unreadable.
            val externalId = node.path("external_id").takeIf { it.isTextual }?.asText()
            val statusValue = node.path("status").takeIf { it.isTextual }?.asText() ?: return null
            val status = CheckRunStatus.entries.firstOrNull { it.apiValue == statusValue } ?: return null
            val conclusion = CheckRunConclusion.entries.firstOrNull { it.apiValue == node.path("conclusion").asText() }
            return CheckRunSummary(id, externalId, name, headSha, status, conclusion)
        }

        // Public for testing — verifies the POST shape, including the Check
        // Run identity fields that GitHub associates with the new run.
        fun encodeCheckRunCreatePayload(request: CheckRunRequest): String = encodeCheckRunPayload(request, includeIdentity = true)

        // A PATCH targets the already identified run, so it carries mutable
        // status/output fields only. GitHub's update endpoint has no head_sha
        // parameter. Although name and external_id are optional update fields,
        // omitting them keeps the run's persisted identity fixed.
        fun encodeCheckRunUpdatePayload(request: CheckRunRequest): String = encodeCheckRunPayload(request, includeIdentity = false)

        // Kept as a creation-payload alias for existing callers and tests.
        fun encodeCheckRunPayload(request: CheckRunRequest): String = encodeCheckRunCreatePayload(request)

        private fun encodeCheckRunPayload(request: CheckRunRequest, includeIdentity: Boolean): String {
            val root: ObjectNode = MAPPER.createObjectNode()
            if (includeIdentity) {
                root.put("name", request.name)
                root.put("head_sha", request.headSha)
                request.externalId?.let { root.put("external_id", it) }
            }
            root.put("status", request.status.apiValue)
            if (request.status == CheckRunStatus.COMPLETED) {
                val conclusion = request.conclusion
                    ?: error("CheckRunRequest with status=COMPLETED must carry a conclusion")
                root.put("conclusion", conclusion.apiValue)
            }
            request.startedAt?.let { root.put("started_at", it) }
            // `completed_at` is only meaningful once the run is over; GitHub
            // ignores it otherwise, and sending it on an in-progress row would
            // claim a finish that has not happened.
            if (request.status == CheckRunStatus.COMPLETED) {
                request.completedAt?.let { root.put("completed_at", it) }
            }
            val output: ObjectNode = root.putObject("output")
            output.put("title", request.outputTitle)
            output.put("summary", request.outputSummary)
            request.outputText?.let { output.put("text", it) }
            if (request.annotations.isNotEmpty()) {
                val arr = output.putArray("annotations")
                // GitHub rejects a request carrying more than 50; the caller
                // caps too, this is the belt to that braces.
                request.annotations.take(MAX_ANNOTATIONS_PER_REQUEST).forEach { a ->
                    val node = arr.addObject()
                    node.put("path", a.path)
                    node.put("start_line", a.startLine)
                    node.put("end_line", a.endLine)
                    node.put("annotation_level", a.level.apiValue)
                    node.put("message", a.message.take(MAX_ANNOTATION_MESSAGE))
                    a.title?.let { node.put("title", it.take(MAX_ANNOTATION_TITLE)) }
                }
            }
            request.detailsUrl?.let { root.put("details_url", it) }
            return MAPPER.writeValueAsString(root)
        }
    }
}

sealed interface CheckRunCreateResult {
    data class Created(val checkRunId: Long) : CheckRunCreateResult
    data class Rejected(val statusCode: Int, val retryable: Boolean) : CheckRunCreateResult
    object Uncertain : CheckRunCreateResult
}

sealed interface CheckRunUpdateResult {
    object Accepted : CheckRunUpdateResult
    data class Rejected(val statusCode: Int) : CheckRunUpdateResult
    object Uncertain : CheckRunUpdateResult
}

data class CheckRunSummary(
    val id: Long,
    val externalId: String?,
    val name: String,
    val headSha: String,
    val status: CheckRunStatus,
    val conclusion: CheckRunConclusion? = null,
)

data class CheckRunPage(val totalCount: Int, val runs: List<CheckRunSummary>)

sealed interface CheckRunLookup {
    data class Found(val checkRun: CheckRunSummary) : CheckRunLookup
    object NotFound : CheckRunLookup
    object Ambiguous : CheckRunLookup
    object Unavailable : CheckRunLookup
}

// Transport-level result of a single GitHub HTTP call. `body` holds the
// response text (the input stream on 2xx, the error stream otherwise);
// `headers` is the raw header map, used to read rate-limit signals.
data class HttpResponse(
    val code: Int,
    val body: String,
    val headers: Map<String, List<String>>,
) {
    val isSuccess: Boolean get() = code in 200..299

    // Call equals through the non-null lookup name so an unusual raw header
    // map with a null key remains safe to inspect.
    fun header(name: String): String? =
        headers.entries.firstOrNull { name.equals(it.key, ignoreCase = true) }
            ?.value?.firstOrNull()
}

// The check names one branch requires, and whether each source could be read.
data class RequiredChecks(
    val names: Set<String>,
    val classicReadable: Boolean,
    val rulesReadable: Boolean,
)

data class CheckRunRequest(
    val name: String,
    val headSha: String,
    val status: CheckRunStatus,
    val conclusion: CheckRunConclusion?,
    val outputTitle: String,
    val outputSummary: String,
    val detailsUrl: String? = null,
    // Optional Markdown detail body (GitHub `output.text`, max 65535
    // chars). Used to surface build-failure reasons in the PR's Checks
    // panel beyond the short summary line.
    val outputText: String? = null,
    // Optional line-level annotations (GitHub `output.annotations`, max 50 per
    // request). Pin a failure to the file and line that caused it.
    val annotations: List<CheckRunAnnotation> = emptyList(),
    // ISO-8601 instants. GitHub renders the elapsed time in the Checks panel
    // itself from these two ("Successful in 7m"), which it cannot do from the
    // delivery time of our requests — a Check Run posted late would otherwise
    // look like a build that took no time at all.
    val startedAt: String? = null,
    val completedAt: String? = null,
    // Sent on lifecycle creates so a response lost in transit can be resolved
    // without posting a second Check Run.
    val externalId: String? = null,
)

// One GitHub Check Run annotation: a diagnostic pinned to a repo-relative
// path and a line range.
data class CheckRunAnnotation(
    val path: String,
    val startLine: Int,
    val endLine: Int,
    val level: CheckRunAnnotationLevel,
    val message: String,
    val title: String? = null,
)

enum class CheckRunAnnotationLevel(val apiValue: String) {
    NOTICE("notice"),
    WARNING("warning"),
    FAILURE("failure"),
}

enum class CheckRunStatus(val apiValue: String) {
    QUEUED("queued"),
    IN_PROGRESS("in_progress"),
    COMPLETED("completed"),
}

data class InstallationInfo(
    val id: Long,
    val accountLogin: String,
    val accountType: String = "",
)

// Result of the App-manifest conversion (the credentials of the App
// GitHub just created on the operator's behalf).
data class ManifestConversion(
    val appId: String,
    val slug: String,
    val pem: String,
    val webhookSecret: String?,
    val htmlUrl: String,
)

// The authenticated App's own record, used to verify it is configured
// with the permissions/events the plugin needs.
data class AppInfo(
    val slug: String,
    val permissions: Map<String, String>,
    val events: List<String>,
)

data class CreatedToken(
    val token: String,
    // null when GitHub's response carried no parseable `expires_at`;
    // AppTokenMinter then applies a conservative default lifetime.
    val expiresAt: Instant?,
)

enum class CheckRunConclusion(val apiValue: String) {
    SUCCESS("success"),
    FAILURE("failure"),
    NEUTRAL("neutral"),
    SKIPPED("skipped"),
    CANCELLED("cancelled"),
    TIMED_OUT("timed_out"),
    ACTION_REQUIRED("action_required"),
}
