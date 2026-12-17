package io.github.dlachouette.teamcity.github.report

import com.intellij.openapi.diagnostic.Logger
import io.github.dlachouette.teamcity.github.api.CheckRunAnnotation
import io.github.dlachouette.teamcity.github.api.CheckRunAnnotationLevel
import io.github.dlachouette.teamcity.github.api.CheckRunConclusion
import io.github.dlachouette.teamcity.github.api.CheckRunRequest
import io.github.dlachouette.teamcity.github.api.CheckRunStatus
import java.io.File
import java.io.RandomAccessFile
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.charset.StandardCharsets
import java.nio.file.AtomicMoveNotSupportedException
import java.nio.file.Files
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.util.Base64
import java.util.UUID

enum class PolicyOutcomeKind {
    FILTER_SKIP,
    REUSED_SUCCESS,
}

/** A queue-cleanup outcome prepared before removal and retained through recovery. */
data class CheckRunPolicyOutcome(
    val kind: PolicyOutcomeKind,
    val conclusion: CheckRunConclusion,
    val outputTitle: String,
    val outputSummary: String,
    val detailsUrl: String? = null,
    val verifiedBuildId: Long? = null,
    val verifiedBuildNumber: String? = null,
    val committed: Boolean = false,
    val previousPhase: CheckRunCreatePhase? = null,
    val previousDesiredStatus: CheckRunStatus? = null,
)

/** Durable identity and progress ledger for every lifecycle Check Run created by this server. */
class OpenCheckRunRegistry(
    private val file: File,
    private val now: () -> Long = System::currentTimeMillis,
    private val terminalRetentionMs: Long = TERMINAL_RETENTION_MS,
    private val maxTerminalEntries: Int = MAX_TERMINAL_ENTRIES,
) {

    data class Entry(
        val promotionId: Long,
        val buildTypeExternalId: String,
        val headSha: String,
        val openedAt: Long,
        val repoSlug: String? = null,
        val checkName: String? = null,
        val externalId: String? = null,
        val checkRunId: Long? = null,
        val desiredStatus: CheckRunStatus? = null,
        val confirmedStatus: CheckRunStatus? = null,
        val createPhase: CheckRunCreatePhase = CheckRunCreatePhase.LEGACY,
        val pendingUpdate: Boolean = false,
        val policyOutcome: CheckRunPolicyOutcome? = null,
        val publicationKind: CheckRunPublicationKind = CheckRunPublicationKind.PROMOTION,
        val publicationIntent: DurableCheckRunPublicationIntent? = null,
    )

    private val entries = HashMap<Long, Entry>()
    private val terminalEntryIds = linkedSetOf<Long>()
    private val pendingChanges = LinkedHashMap<Long, Entry?>()
    private var correlationNamespace: String = UUID.randomUUID().toString()
    private var namespaceDirty = true
    private val promotionLocks = Array(64) { Any() }
    private val marker = File(file.absoluteFile.parentFile, "${file.name}.initialized")
    private var journalEventCount = 0
    private var needsCompaction = false

    @Volatile
    var available: Boolean = true
        private set

    val path: String get() = file.absolutePath

    @Synchronized
    fun correlationNamespace(): String? = correlationNamespace.takeIf { available }

    fun nowMillis(): Long = now()

    fun entry(promotionId: Long): Entry? = synchronized(this) { entries[promotionId] }

    fun snapshot(): List<Entry> = synchronized(this) { entries.values.sortedBy { it.openedAt } }

    fun openEntries(): List<Entry> = snapshot().filterNot(::isTerminal)

    fun promotionOpenEntries(): List<Entry> = openEntries().filter {
        it.publicationKind == CheckRunPublicationKind.PROMOTION && it.createPhase != CheckRunCreatePhase.REJECTED
    }

    @Synchronized
    fun pendingPublicationEntries(
        nowMillis: Long,
        excludedPromotionIds: Set<Long>,
        limit: Int,
    ): List<Entry> {
        if (limit <= 0) return emptyList()
        val order = compareBy<Entry> { it.publicationIntent?.queuedAtMillis ?: Long.MAX_VALUE }
            .thenBy { it.promotionId }
        val selected = java.util.PriorityQueue<Entry>(limit, order.reversed())
        entries.values.forEach { entry ->
            val intent = entry.publicationIntent ?: return@forEach
            if (intent.nextAttemptAtMillis > nowMillis || entry.promotionId in excludedPromotionIds) return@forEach
            if (selected.size < limit) {
                selected += entry
            } else if (order.compare(entry, selected.peek()) < 0) {
                selected.poll()
                selected += entry
            }
        }
        return selected.toList().sortedWith(order)
    }

    @Synchronized
    fun publicationIntentCount(): Int = entries.values.count { it.publicationIntent != null }

    @Synchronized
    fun updatePublicationIntent(
        promotionId: Long,
        generation: Long,
        update: (DurableCheckRunPublicationIntent) -> DurableCheckRunPublicationIntent,
    ): Boolean {
        val current = entries[promotionId] ?: return false
        val intent = current.publicationIntent ?: return false
        if (intent.generation != generation) return false
        if (!save(current.copy(publicationIntent = update(intent)))) return false
        return flush()
    }

    @Synchronized
    fun deleteAndFlush(promotionId: Long): Boolean {
        if (!available) return false
        entries.remove(promotionId)
        terminalEntryIds.remove(promotionId)
        pendingChanges[promotionId] = null
        return flush()
    }

    fun size(): Int = synchronized(this) { entries.size }

    fun <T> withPromotionLock(promotionId: Long, action: () -> T): T {
        val index = (promotionId xor (promotionId ushr 32)).toInt().and(Int.MAX_VALUE) % promotionLocks.size
        return synchronized(promotionLocks[index]) { action() }
    }

    @Synchronized
    fun save(entry: Entry): Boolean {
        if (!available) return false
        entries[entry.promotionId] = entry
        if (isTerminal(entry)) terminalEntryIds += entry.promotionId else terminalEntryIds.remove(entry.promotionId)
        pendingChanges[entry.promotionId] = entry
        pruneTerminalEntries()
        return true
    }

    @Synchronized
    fun load(): Boolean {
        entries.clear()
        terminalEntryIds.clear()
        pendingChanges.clear()
        journalEventCount = 0
        needsCompaction = false
        val generatedNamespace = correlationNamespace
        if (!file.exists()) {
            available = !marker.exists()
            if (!available) {
                LOG.warn("Open Check Run registry at $file is missing although its initialized marker exists; Check Run writes are paused until it is restored")
            }
            return available
        }
        val loaded = linkedMapOf<Long, Entry>()
        val baseIds = hashSetOf<Long>()
        var invalid = false
        var hasLegacy = false
        var journalStarted = false
        var loadedJournalEvents = 0
        var storedNamespace: String? = null
        try {
            file.readLines(StandardCharsets.UTF_8).forEach { line ->
                if (line.isBlank()) return@forEach
                // v4 is shared: compacted policy snapshots have a promotion id
                // in column two, while journal records have an operation tag.
                if (line.startsWith("v3\t") || line.startsWith("v4\tU\t") ||
                    line.startsWith("v4\tN\t") || line.startsWith("v4\tD\t")
                ) {
                    journalStarted = true
                    loadedJournalEvents++
                    when (val event = parseEvent(line)) {
                        is RegistryEvent.Upsert -> loaded[event.entry.promotionId] = event.entry
                        is RegistryEvent.Delete -> loaded.remove(event.promotionId)
                        is RegistryEvent.Namespace -> {
                            if (storedNamespace != null && storedNamespace != event.value) invalid = true
                            storedNamespace = event.value
                        }
                        null -> invalid = true
                    }
                } else {
                    if (journalStarted) invalid = true
                    val parsed = parse(line)
                    if (parsed == null || !baseIds.add(parsed.promotionId)) {
                        invalid = true
                    } else {
                        loaded[parsed.promotionId] = parsed
                        if (parsed.createPhase == CheckRunCreatePhase.LEGACY) hasLegacy = true
                    }
                }
            }
            synchronized(this) {
                entries.clear()
                entries.putAll(loaded)
                terminalEntryIds.clear()
                loaded.values.filter(::isTerminal).forEach { terminalEntryIds += it.promotionId }
                correlationNamespace = storedNamespace ?: generatedNamespace
                namespaceDirty = storedNamespace == null && !invalid
                available = !invalid
                journalEventCount = loadedJournalEvents
                // A clean load of the old four-column format is compacted to
                // the current snapshot schema at the next flush, while
                // retaining LEGACY state so it cannot be mistaken for a run id.
                needsCompaction = !invalid && (
                    hasLegacy || storedNamespace == null || loadedJournalEvents >= MAX_JOURNAL_EVENTS || file.length() >= MAX_JOURNAL_BYTES
                )
            }
            if (invalid) {
                LOG.warn("Open Check Run registry at $file contains invalid or duplicate rows; Check Run writes are paused until it is repaired")
            } else {
                pruneTerminalEntries()
            }
            return available
        } catch (e: Exception) {
            available = false
            pendingChanges.clear()
            needsCompaction = false
            LOG.warn("Could not read open Check Run registry at $file; Check Run writes are paused until it is repaired: ${e.message}")
            return false
        }
    }

    /** Append and force changed rows before network side effects. */
    @Synchronized
    fun flush(): Boolean {
        if (!available) return false
        if (!file.exists() && marker.exists()) {
            available = false
            LOG.warn("Open Check Run registry at $file disappeared after initialization; Check Run writes are paused until it is restored")
            return false
        }
        if (pendingChanges.isEmpty() && !needsCompaction && !namespaceDirty && marker.exists()) return true
        try {
            val parent = file.absoluteFile.parentFile
            parent?.mkdirs()
            if (needsCompaction) {
                compactSnapshot(parent)
                pendingChanges.clear()
                journalEventCount = 0
                needsCompaction = false
                namespaceDirty = false
            } else if (pendingChanges.isNotEmpty() || namespaceDirty) {
                val eventCount = pendingChanges.size
                val events = buildString {
                    if (namespaceDirty) append("v3\tN\t$correlationNamespace\n")
                    pendingChanges.entries.forEach { (promotionId, entry) ->
                        append(if (entry == null) "v3\tD\t$promotionId\n" else encodeEvent(entry))
                    }
                }
                val separator = if (file.exists() && file.length() > 0 && !endsWithNewline(file)) "\n" else ""
                val bytes = (separator + events).toByteArray(StandardCharsets.UTF_8)
                FileChannel.open(
                    file.toPath(),
                    StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE,
                    StandardOpenOption.APPEND,
                ).use { channel ->
                    val buffer = ByteBuffer.wrap(bytes)
                    while (buffer.hasRemaining()) channel.write(buffer)
                    channel.force(true)
                }
                journalEventCount += eventCount
                pendingChanges.clear()
                namespaceDirty = false
                if (journalEventCount >= MAX_JOURNAL_EVENTS || file.length() >= MAX_JOURNAL_BYTES) {
                    compactSnapshot(parent)
                    journalEventCount = 0
                }
            }
            if (!marker.exists()) {
                Files.writeString(marker.toPath(), "initialized\n", StandardCharsets.UTF_8)
                FileChannel.open(marker.toPath(), StandardOpenOption.WRITE).use { it.force(true) }
            }
            return true
        } catch (e: Exception) {
            available = false
            LOG.warn("Could not write open Check Run registry at $file; Check Run writes are paused until storage is available: ${e.message}")
            return false
        }
    }

    private fun compactSnapshot(parent: File?) {
        val tmp = File(parent, "${file.name}.tmp")
        val contents = entries.values.sortedBy { it.openedAt }.joinToString("") { encode(it) } +
            "v3\tN\t$correlationNamespace\n"
        Files.writeString(tmp.toPath(), contents, StandardCharsets.UTF_8)
        FileChannel.open(tmp.toPath(), StandardOpenOption.WRITE).use { it.force(true) }
        try {
            Files.move(tmp.toPath(), file.toPath(), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
        } catch (_: AtomicMoveNotSupportedException) {
            Files.move(tmp.toPath(), file.toPath(), StandardCopyOption.REPLACE_EXISTING)
        }
    }

    private fun endsWithNewline(target: File): Boolean = RandomAccessFile(target, "r").use { raf ->
        raf.seek(raf.length() - 1)
        raf.read() == '\n'.code
    }

    private fun pruneTerminalEntries() {
        val terminal = terminalEntryIds.mapNotNull(entries::get)
        // A standalone POST has no external_id for safe lookup after a lost
        // response. Keep its uncertain row as a durable deduplication
        // tombstone; count and age pruning could otherwise permit a duplicate
        // Check Run after webhook redelivery.
        val prunableTerminal = terminal.filterNot(::isUncertainStandaloneCreate)
        val cutoff = now() - terminalRetentionMs
        val expired = prunableTerminal.filter { it.openedAt < cutoff }
        val expiredIds = expired.mapTo(hashSetOf()) { it.promotionId }
        val retained = prunableTerminal.filterNot { it.promotionId in expiredIds }.sortedBy { it.openedAt }
        val excessCount = (retained.size - maxTerminalEntries.coerceAtLeast(0)).coerceAtLeast(0)
        val removeIds = expiredIds + retained.take(excessCount).map { it.promotionId }
        removeIds.forEach { promotionId ->
            entries.remove(promotionId)
            terminalEntryIds.remove(promotionId)
            pendingChanges[promotionId] = null
        }
    }

    private fun isTerminal(entry: Entry): Boolean = entry.publicationIntent == null && (
        entry.createPhase == CheckRunCreatePhase.COMPLETED || entry.createPhase == CheckRunCreatePhase.ABANDONED ||
            (entry.publicationKind != CheckRunPublicationKind.PROMOTION &&
                (entry.createPhase == CheckRunCreatePhase.UNCERTAIN || entry.createPhase == CheckRunCreatePhase.REJECTED))
        )

    private fun isUncertainStandaloneCreate(entry: Entry): Boolean =
        entry.publicationKind != CheckRunPublicationKind.PROMOTION && entry.createPhase == CheckRunCreatePhase.UNCERTAIN

    private fun encode(entry: Entry): String = buildList {
        add("v5")
        addAll(listOf(
        entry.promotionId.toString(),
        encodeField(entry.buildTypeExternalId),
        encodeField(entry.repoSlug.orEmpty()),
        encodeField(entry.checkName.orEmpty()),
        encodeField(entry.headSha),
        encodeField(entry.externalId.orEmpty()),
        entry.checkRunId?.toString().orEmpty(),
        entry.desiredStatus?.apiValue.orEmpty(),
        entry.confirmedStatus?.apiValue.orEmpty(),
        entry.createPhase.name,
        entry.pendingUpdate.toString(),
        entry.openedAt.toString(),
        ))
        add(entry.policyOutcome?.let(::encodePolicyOutcome).orEmpty())
        add(entry.publicationKind.name)
        add(entry.publicationIntent?.let(::encodePublicationIntent).orEmpty())
    }.joinToString("\t") + "\n"

    private fun encodeEvent(entry: Entry): String = "v4\tU\t" + encode(entry).substringAfter('\t')

    private fun parseEvent(line: String): RegistryEvent? {
        val fields = line.split('\t')
        if (fields.size < 3 || fields[0] !in setOf("v3", "v4")) return null
        return when (fields[1]) {
            "N" -> {
                if (fields.size != 3) null
                else runCatching { UUID.fromString(fields[2]).toString() }.getOrNull()?.let(RegistryEvent::Namespace)
            }
            "D" -> {
                if (fields.size != 3) null
                else fields[2].toLongOrNull()?.let(RegistryEvent::Delete)
            }
            "U" -> {
                val rowVersion = when {
                    fields[0] == "v4" && fields.size == 17 -> "v5"
                    fields[0] == "v3" && fields.size == 15 -> "v4"
                    fields[0] == "v3" && fields.size == 14 -> "v2"
                    else -> return null
                }
                val entry = parse((listOf(rowVersion) + fields.drop(2)).joinToString("\t")) ?: return null
                RegistryEvent.Upsert(entry)
            }
            else -> null
        }
    }

    private fun parse(line: String): Entry? {
        val fields = line.split('\t')
        if (fields.size == 4) {
            val id = fields[0].toLongOrNull() ?: return null
            val openedAt = fields[3].toLongOrNull() ?: return null
            if (fields[1].isBlank() || fields[2].isBlank()) return null
            return Entry(
                promotionId = id,
                buildTypeExternalId = fields[1],
                headSha = fields[2],
                openedAt = openedAt,
            )
        }
        val isV2 = fields.size == 13 && fields[0] == "v2"
        val isV4 = fields.size == 14 && fields[0] == "v4"
        val isV5 = fields.size == 16 && fields[0] == "v5"
        if (!isV2 && !isV4 && !isV5) return null

        val id = fields[1].toLongOrNull() ?: return null
        val buildType = decodeField(fields[2]) ?: return null
        val repo = decodeField(fields[3]) ?: return null
        val checkName = decodeField(fields[4]) ?: return null
        val sha = decodeField(fields[5]) ?: return null
        val externalId = decodeField(fields[6]) ?: return null
        val runId = fields[7].takeIf { it.isNotEmpty() }?.toLongOrNull()
        if (fields[7].isNotEmpty() && runId == null) return null
        val desired = if (fields[8].isEmpty()) null else parseStatus(fields[8]) ?: return null
        val confirmed = if (fields[9].isEmpty()) null else parseStatus(fields[9]) ?: return null
        val phase = runCatching { CheckRunCreatePhase.valueOf(fields[10]) }.getOrNull() ?: return null
        val pendingUpdate = fields[11].toBooleanStrictOrNull() ?: return null
        val openedAt = fields[12].toLongOrNull() ?: return null
        val policyOutcome = if (isV4 || (isV5 && fields[13].isNotEmpty())) {
            decodePolicyOutcome(fields[13]) ?: return null
        } else null
        val publicationKind = if (isV5) {
            runCatching { CheckRunPublicationKind.valueOf(fields[14]) }.getOrNull() ?: return null
        } else {
            CheckRunPublicationKind.PROMOTION
        }
        val publicationIntent = if (isV5 && fields[15].isNotEmpty()) decodePublicationIntent(fields[15]) ?: return null else null
        if (buildType.isBlank() || sha.isBlank()) return null
        if (phase != CheckRunCreatePhase.LEGACY && (repo.isBlank() || checkName.isBlank())) return null
        if (phase != CheckRunCreatePhase.LEGACY && phase != CheckRunCreatePhase.ABANDONED &&
            publicationKind == CheckRunPublicationKind.PROMOTION &&
            (externalId.isBlank() || desired == null)
        ) return null
        if ((phase == CheckRunCreatePhase.ACTIVE || phase == CheckRunCreatePhase.COMPLETED) && runId == null) return null
        return Entry(
            promotionId = id,
            buildTypeExternalId = buildType,
            headSha = sha,
            openedAt = openedAt,
            repoSlug = repo.takeIf { it.isNotEmpty() },
            checkName = checkName.takeIf { it.isNotEmpty() },
            externalId = externalId.takeIf { it.isNotEmpty() },
            checkRunId = runId,
            desiredStatus = desired,
            confirmedStatus = confirmed,
            createPhase = phase,
            pendingUpdate = pendingUpdate,
            policyOutcome = policyOutcome,
            publicationKind = publicationKind,
            publicationIntent = publicationIntent,
        )
    }

    private fun encodePolicyOutcome(outcome: CheckRunPolicyOutcome?): String {
        if (outcome == null) return ""
        return listOf(
            outcome.kind.name,
            outcome.conclusion.apiValue,
            encodeField(outcome.outputTitle),
            encodeField(outcome.outputSummary),
            outcome.detailsUrl?.let(::encodeField) ?: NULL_FIELD,
            outcome.verifiedBuildId?.toString() ?: NULL_FIELD,
            outcome.verifiedBuildNumber?.let(::encodeField) ?: NULL_FIELD,
            outcome.committed.toString(),
            outcome.previousPhase?.name ?: NULL_FIELD,
            outcome.previousDesiredStatus?.apiValue ?: NULL_FIELD,
        ).joinToString(":")
    }

    private fun decodePolicyOutcome(value: String): CheckRunPolicyOutcome? {
        if (value.isEmpty()) return null
        val fields = value.split(':')
        if (fields.size != 10) return null
        val kind = runCatching { PolicyOutcomeKind.valueOf(fields[0]) }.getOrNull() ?: return null
        val conclusion = CheckRunConclusion.entries.firstOrNull { it.apiValue == fields[1] } ?: return null
        val title = decodeField(fields[2]) ?: return null
        val summary = decodeField(fields[3]) ?: return null
        val detailsUrl = if (fields[4] == NULL_FIELD) null else decodeField(fields[4]) ?: return null
        val verifiedBuildId = fields[5].takeIf { it != NULL_FIELD }?.toLongOrNull()
        if (fields[5] != NULL_FIELD && verifiedBuildId == null) return null
        val verifiedBuildNumber = if (fields[6] == NULL_FIELD) null else decodeField(fields[6]) ?: return null
        val committed = fields[7].toBooleanStrictOrNull() ?: return null
        val previousPhase = fields[8].takeIf { it != NULL_FIELD }?.let {
            runCatching { CheckRunCreatePhase.valueOf(it) }.getOrNull() ?: return null
        }
        val previousDesired = fields[9].takeIf { it != NULL_FIELD }?.let {
            CheckRunStatus.entries.firstOrNull { status -> status.apiValue == it } ?: return null
        }
        if (title.isBlank() || summary.isBlank()) return null
        if (kind == PolicyOutcomeKind.FILTER_SKIP &&
            (conclusion != CheckRunConclusion.SKIPPED || verifiedBuildId != null || verifiedBuildNumber != null)
        ) return null
        if (kind == PolicyOutcomeKind.REUSED_SUCCESS &&
            (conclusion != CheckRunConclusion.SUCCESS || verifiedBuildId == null || verifiedBuildNumber.isNullOrBlank())
        ) return null
        return CheckRunPolicyOutcome(
            kind = kind,
            conclusion = conclusion,
            outputTitle = title,
            outputSummary = summary,
            detailsUrl = detailsUrl,
            verifiedBuildId = verifiedBuildId,
            verifiedBuildNumber = verifiedBuildNumber,
            committed = committed,
            previousPhase = previousPhase,
            previousDesiredStatus = previousDesired,
        )
    }

    private fun encodePublicationIntent(intent: DurableCheckRunPublicationIntent): String = buildList {
        add(intent.action.name)
        add(encodeField(intent.label))
        add(intent.generation.toString())
        add(intent.queuedAtMillis.toString())
        add(intent.attempts.toString())
        add(intent.nextAttemptAtMillis.toString())
        add(intent.lastError?.let(::encodeField) ?: NULL_FIELD)
        add(intent.request?.let(::encodeCheckRunRequest)?.let(::encodeField) ?: NULL_FIELD)
        if (intent.origin != CheckRunPublicationOrigin.LIFECYCLE) {
            add(intent.origin.name)
            add(intent.inferredWrite?.generation?.toString() ?: NULL_FIELD)
            add(intent.inferredWrite?.conclusion?.name ?: NULL_FIELD)
        }
    }.joinToString(":")

    private fun decodePublicationIntent(value: String): DurableCheckRunPublicationIntent? {
        val fields = value.split(':')
        if (fields.size != 8 && fields.size != 11) return null
        val action = runCatching { CheckRunPublicationAction.valueOf(fields[0]) }.getOrNull() ?: return null
        val label = decodeField(fields[1]) ?: return null
        val generation = fields[2].toLongOrNull()?.takeIf { it > 0 } ?: return null
        val queuedAt = fields[3].toLongOrNull() ?: return null
        val attempts = fields[4].toIntOrNull()?.takeIf { it >= 0 } ?: return null
        val nextAttempt = fields[5].toLongOrNull() ?: return null
        val lastError = if (fields[6] == NULL_FIELD) null else decodeField(fields[6]) ?: return null
        val request = if (fields[7] == NULL_FIELD) null else decodeField(fields[7])?.let(::decodeCheckRunRequest) ?: return null
        if ((action == CheckRunPublicationAction.PUBLISH) != (request != null)) return null
        if (action == CheckRunPublicationAction.LOOKUP_ONLY && label.isBlank()) return null
        val origin = if (fields.size == 11) {
            runCatching { CheckRunPublicationOrigin.valueOf(fields[8]) }.getOrNull() ?: return null
        } else CheckRunPublicationOrigin.LIFECYCLE
        val inferredWrite = if (fields.size == 11 && (fields[9] != NULL_FIELD || fields[10] != NULL_FIELD)) {
            val writtenGeneration = fields[9].toLongOrNull()?.takeIf { it > 0 } ?: return null
            val writtenConclusion = runCatching { CheckRunConclusion.valueOf(fields[10]) }.getOrNull() ?: return null
            InferredCheckRunWrite(writtenGeneration, writtenConclusion)
        } else null
        when (origin) {
            CheckRunPublicationOrigin.LIFECYCLE -> if (fields.size != 8) return null
            CheckRunPublicationOrigin.FALLBACK -> {
                if (request?.status != CheckRunStatus.COMPLETED || request.conclusion == null) return null
                if (inferredWrite != null && inferredWrite != InferredCheckRunWrite(generation, request.conclusion)) return null
            }
            CheckRunPublicationOrigin.QUEUE_CANCELLATION -> {
                if (request?.status != CheckRunStatus.COMPLETED || request.conclusion != CheckRunConclusion.CANCELLED) return null
                if (inferredWrite != null && inferredWrite.generation >= generation) return null
            }
        }
        return DurableCheckRunPublicationIntent(
            action = action,
            request = request,
            label = label,
            generation = generation,
            queuedAtMillis = queuedAt,
            attempts = attempts,
            nextAttemptAtMillis = nextAttempt,
            lastError = lastError,
            origin = origin,
            inferredWrite = inferredWrite,
        )
    }

    private fun encodeCheckRunRequest(request: CheckRunRequest): String {
        val annotations = request.annotations.joinToString(",") { annotation ->
            listOf(
                encodeField(annotation.path),
                annotation.startLine.toString(),
                annotation.endLine.toString(),
                annotation.level.name,
                encodeField(annotation.message),
                annotation.title?.let(::encodeField) ?: NULL_FIELD,
            ).joinToString(".")
        }
        return listOf(
            encodeField(request.name),
            encodeField(request.headSha),
            request.status.name,
            request.conclusion?.name ?: NULL_FIELD,
            encodeField(request.outputTitle),
            encodeField(request.outputSummary),
            request.detailsUrl?.let(::encodeField) ?: NULL_FIELD,
            request.outputText?.let(::encodeField) ?: NULL_FIELD,
            annotations,
            request.startedAt?.let(::encodeField) ?: NULL_FIELD,
            request.completedAt?.let(::encodeField) ?: NULL_FIELD,
            request.externalId?.let(::encodeField) ?: NULL_FIELD,
        ).joinToString(":")
    }

    private fun decodeCheckRunRequest(value: String): CheckRunRequest? {
        val fields = value.split(':')
        if (fields.size != 12) return null
        val name = decodeField(fields[0]) ?: return null
        val headSha = decodeField(fields[1]) ?: return null
        val status = runCatching { CheckRunStatus.valueOf(fields[2]) }.getOrNull() ?: return null
        val conclusion = if (fields[3] == NULL_FIELD) null else runCatching {
            CheckRunConclusion.valueOf(fields[3])
        }.getOrNull() ?: return null
        val title = decodeField(fields[4]) ?: return null
        val summary = decodeField(fields[5]) ?: return null
        val detailsUrl = if (fields[6] == NULL_FIELD) null else decodeField(fields[6]) ?: return null
        val outputText = if (fields[7] == NULL_FIELD) null else decodeField(fields[7]) ?: return null
        val annotations = if (fields[8].isEmpty()) emptyList() else fields[8].split(',').map { encoded ->
            val annotation = encoded.split('.')
            if (annotation.size != 6) return null
            CheckRunAnnotation(
                path = decodeField(annotation[0]) ?: return null,
                startLine = annotation[1].toIntOrNull()?.takeIf { it > 0 } ?: return null,
                endLine = annotation[2].toIntOrNull()?.takeIf { it > 0 } ?: return null,
                level = runCatching { CheckRunAnnotationLevel.valueOf(annotation[3]) }.getOrNull() ?: return null,
                message = decodeField(annotation[4]) ?: return null,
                title = if (annotation[5] == NULL_FIELD) null else decodeField(annotation[5]) ?: return null,
            )
        }
        if (annotations.size > 50) return null
        val startedAt = if (fields[9] == NULL_FIELD) null else decodeField(fields[9]) ?: return null
        val completedAt = if (fields[10] == NULL_FIELD) null else decodeField(fields[10]) ?: return null
        val externalId = if (fields[11] == NULL_FIELD) null else decodeField(fields[11]) ?: return null
        return CheckRunRequest(
            name = name,
            headSha = headSha,
            status = status,
            conclusion = conclusion,
            outputTitle = title,
            outputSummary = summary,
            detailsUrl = detailsUrl,
            outputText = outputText,
            annotations = annotations,
            startedAt = startedAt,
            completedAt = completedAt,
            externalId = externalId,
        )
    }

    private fun parseStatus(value: String): CheckRunStatus? =
        CheckRunStatus.entries.firstOrNull { it.apiValue == value }

    private fun encodeField(value: String): String =
        Base64.getUrlEncoder().withoutPadding().encodeToString(value.toByteArray(StandardCharsets.UTF_8))

    private fun decodeField(value: String): String? = try {
        String(Base64.getUrlDecoder().decode(value), StandardCharsets.UTF_8)
    } catch (_: IllegalArgumentException) {
        null
    }

    private sealed interface RegistryEvent {
        data class Upsert(val entry: Entry) : RegistryEvent
        data class Delete(val promotionId: Long) : RegistryEvent
        data class Namespace(val value: String) : RegistryEvent
    }

    companion object {
        private val LOG = Logger.getInstance(OpenCheckRunRegistry::class.java.name)

        const val FILE_NAME: String = "open-check-runs.tsv"
        private const val NULL_FIELD = "~"
        const val MAX_JOURNAL_EVENTS: Int = 512
        const val MAX_JOURNAL_BYTES: Long = 1_048_576L
        const val MAX_TERMINAL_ENTRIES: Int = 4_096
        const val TERMINAL_RETENTION_MS: Long = 90L * 24 * 60 * 60 * 1_000
    }
}

enum class CheckRunCreatePhase {
    RESERVED,
    POLICY_PENDING,
    POSTING,
    UNCERTAIN,
    RETRYABLE,
    REJECTED,
    ACTIVE,
    COMPLETED,
    ABANDONED,
    LEGACY,
}

enum class CheckRunPublicationKind {
    PROMOTION,
    STANDALONE_SKIP,
    STANDALONE_REUSE,
}

enum class CheckRunPublicationAction {
    PUBLISH,
    LOOKUP_ONLY,
}

enum class CheckRunPublicationOrigin {
    LIFECYCLE,
    FALLBACK,
    QUEUE_CANCELLATION,
}

/** A terminal fallback was durably recorded immediately before its HTTP write. */
data class InferredCheckRunWrite(val generation: Long, val conclusion: CheckRunConclusion)

data class DurableCheckRunPublicationIntent(
    val action: CheckRunPublicationAction,
    val request: CheckRunRequest?,
    val label: String,
    val generation: Long,
    val queuedAtMillis: Long,
    val attempts: Int = 0,
    val nextAttemptAtMillis: Long = queuedAtMillis,
    val lastError: String? = null,
    val origin: CheckRunPublicationOrigin = CheckRunPublicationOrigin.LIFECYCLE,
    val inferredWrite: InferredCheckRunWrite? = null,
)
