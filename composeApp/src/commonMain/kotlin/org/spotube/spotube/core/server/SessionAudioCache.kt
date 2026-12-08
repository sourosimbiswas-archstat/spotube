package org.spotube.spotube.core.server

import io.ktor.client.HttpClient
import io.ktor.client.request.header
import io.ktor.client.request.prepareGet
import io.ktor.client.statement.HttpResponse
import io.ktor.client.statement.bodyAsChannel
import io.ktor.http.ContentType
import io.ktor.http.Headers
import io.ktor.http.HeadersBuilder
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.content.OutgoingContent
import io.ktor.server.application.ApplicationCall
import io.ktor.server.response.respond
import io.ktor.utils.io.ByteWriteChannel
import io.ktor.utils.io.readAvailable
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.coroutines.coroutineContext
import okio.FileSystem
import okio.IOException
import okio.Path
import okio.SYSTEM
import okio.use
import kotlin.math.min
import kotlin.time.TimeSource

/**
 * The tracks of this session, downloaded to disk ahead of the player, the way big streaming apps
 * do it: the player reads from the local file, so a slow or broken connection is absorbed by
 * what is already downloaded instead of stalling playback, and a failed link is replaced
 * (error ladder in [download]) while the player keeps reading.
 *
 * - A track the player asks for is downloaded whole. Complete files go to the music cache
 *   ([onComplete]), so playing a track again needs no network.
 * - The next track gets its first [prefetch] seconds, so it starts at once.
 * - Partial files of skipped tracks stay until the app restarts (the session ends), so going back
 *   resumes from disk; only past [sizeLimitBytes] are the least recently used dropped.
 *
 * Files are downloaded from byte 0 in order; a seek past what is downloaded is streamed directly
 * by the caller ([serve] returns false) while the download carries on.
 */
internal class SessionAudioCache(
    private val dir: Path,
    private val httpClient: HttpClient,
    private val scope: CoroutineScope,
    /** The track's stream link; forceRefresh asks the plugin for a fresh one. */
    private val resolveUrl: suspend (trackId: String, forceRefresh: Boolean) -> String?,
    /** Forgets a link that failed. */
    private val invalidateUrl: suspend (trackId: String, url: String) -> Unit,
    private val sizeLimitBytes: () -> Long,
    private val onComplete: suspend (trackId: String, file: Path, size: Long, contentType: String) -> Unit,
    private val fileSystem: FileSystem = FileSystem.SYSTEM,
    private val retryDelaysMs: List<Long> = StreamProxy.TRANSIENT_RETRY_DELAYS_MS,
    private val log: (String) -> Unit = {},
) {
    /** What is on disk: bytes from 0 to [have], of a file of [size] (null until the first response). */
    private data class State(
        val have: Long = 0,
        val size: Long? = null,
        val contentType: String = "application/octet-stream",
        /** Bumped when the link now serves a different file and the download restarts. */
        val generation: Int = 0,
        /** The download stopped: link dead and no replacement. A later request retries. */
        val failed: Boolean = false,
    )

    private class Entry(val trackId: String, val file: Path) {
        val state = MutableStateFlow(State())
        /** Play time to have on disk; Long.MAX_VALUE for the whole file. */
        var targetMs = 0L
        var durationMs = 0L
        var job: Job? = null
        var readers = 0
        var lastUsed = TimeSource.Monotonic.markNow()
        var committed = false

        fun wantBytes(size: Long?): Long = when {
            targetMs == Long.MAX_VALUE || durationMs <= 0 || size == null -> Long.MAX_VALUE
            // Headers, seek table and cover art sit before the audio.
            else -> size * min(targetMs, durationMs) / durationMs + HEADER_SLACK_BYTES
        }
    }

    private val entries = mutableMapOf<String, Entry>()
    private val lock = Mutex()

    init {
        // A new session: what the last one left is not trusted (it may be cut short).
        runCatching {
            if (fileSystem.exists(dir)) fileSystem.deleteRecursively(dir)
            fileSystem.createDirectories(dir)
        }.onFailure { log("Session audio directory unavailable: ${it.message}") }
    }

    /** Gets the first [seconds] of a track on disk, unless more is already wanted. */
    suspend fun prefetch(trackId: String, seconds: Int, durationMs: Long) {
        val entry = lock.withLock {
            val e = entryLocked(trackId) ?: return
            e.durationMs = durationMs
            e.targetMs = maxOf(e.targetMs, seconds * 1000L)
            e
        }
        ensureDownloading(entry)
    }

    /**
     * Answers the player's GET from the session file. Returns false when the caller should stream
     * directly instead: a seek far past the downloaded part, or no download possible.
     * [fileChanged] answers the request itself (409) when the player holds another file's bytes.
     */
    suspend fun serve(
        call: ApplicationCall,
        trackId: String,
        durationMs: Long,
        fileChanged: suspend (size: Long) -> Boolean,
    ): Boolean {
        val rangeHeader = call.request.headers[HttpHeaders.Range]
        val start = rangeHeader?.let(::rangeRequestStart) ?: if (rangeHeader == null) 0L else return false
        val entry = lock.withLock {
            val e = entryLocked(trackId) ?: return false
            e.durationMs = durationMs
            e.targetMs = Long.MAX_VALUE
            e.readers++
            e
        }
        try {
            ensureDownloading(entry)
            val state = withTimeoutOrNull(FIRST_BYTES_TIMEOUT_MS) {
                entry.state.first { it.size != null || it.failed || it.have > start }
            }
            val size = state?.size
            if (state == null || size == null || (state.failed && state.have <= start)) return false
            if (start >= size) {
                call.respond(object : OutgoingContent.NoContent() {
                    override val status = HttpStatusCode.RequestedRangeNotSatisfiable
                    override val headers = HeadersBuilder().apply { append(HttpHeaders.ContentRange, "bytes */$size") }.build()
                })
                return true
            }
            if (start > state.have + FAR_SEEK_BYTES) return false
            if (fileChanged(size)) return true

            val end = rangeHeader?.substringAfter('-', "")?.trim()?.toLongOrNull()?.coerceAtMost(size - 1) ?: (size - 1)
            val partial = rangeHeader != null
            val generation = state.generation
            call.respond(object : OutgoingContent.WriteChannelContent() {
                override val status = if (partial) HttpStatusCode.PartialContent else HttpStatusCode.OK
                override val contentLength = end - start + 1
                override val contentType = runCatching { ContentType.parse(state.contentType) }.getOrNull()
                override val headers: Headers = HeadersBuilder().apply {
                    append(HttpHeaders.AcceptRanges, "bytes")
                    if (partial) append(HttpHeaders.ContentRange, "bytes $start-$end/$size")
                }.build()

                override suspend fun writeTo(channel: ByteWriteChannel) = copy(entry, generation, start, end, channel)
            })
            return true
        } finally {
            lock.withLock {
                entry.readers--
                entry.lastUsed = TimeSource.Monotonic.markNow()
            }
        }
    }

    /** Copies bytes [start]..[end] to the player as the download brings them in. */
    private suspend fun copy(entry: Entry, generation: Int, start: Long, end: Long, channel: ByteWriteChannel) {
        val buffer = ByteArray(COPY_BUFFER_BYTES)
        var pos = start
        fileSystem.openReadOnly(entry.file).use { file ->
            while (pos <= end) {
                val state = entry.state.first { it.have > pos || it.failed || it.generation != generation }
                // Ending the response makes the player reconnect from where it stopped; the proxy then
                // sees the file changed (409, reload) or the download is retried.
                if (state.generation != generation) throw IOException("stream of ${entry.trackId} changed mid-track")
                if (state.have <= pos) {
                    ensureDownloading(entry)
                    throw IOException("download of ${entry.trackId} stopped at $pos")
                }
                val n = file.read(pos, buffer, 0, min(buffer.size.toLong(), min(state.have, end + 1) - pos).toInt())
                if (n <= 0) throw IOException("session file of ${entry.trackId} is shorter than recorded")
                channel.writeFully(buffer, 0, n)
                channel.flush()
                pos += n
            }
        }
    }

    private fun entryLocked(trackId: String): Entry? = entries[trackId] ?: run {
        val file = dir / "${trackId.filter { it.isLetterOrDigit() || it == '-' || it == '_' }}.part"
        if (runCatching { fileSystem.write(file) {} }.isFailure) return null
        Entry(trackId, file).also { entries[trackId] = it }
    }.also { it.lastUsed = TimeSource.Monotonic.markNow() }

    /**
     * Starts the download unless it runs, is done, or already has what is wanted. [Entry.job] is
     * set and cleared under [lock], together with the decision to stop, so a wish for more that
     * arrives while a download stops is never lost.
     */
    private suspend fun ensureDownloading(entry: Entry) {
        lock.withLock {
            val state = entry.state.value
            if (entry.job != null) return
            if (state.size != null && state.have >= minOf(state.size, entry.wantBytes(state.size))) return
            entry.state.update { it.copy(failed = false) }
            entry.job = scope.launch {
                try {
                    download(entry)
                } finally {
                    withContext(NonCancellable) { lock.withLock { if (entry.job === coroutineContext[Job]) entry.job = null } }
                }
            }
        }
    }

    /** True (and the download marked stopped) when nothing more is wanted right now. */
    private suspend fun stopIfEnough(entry: Entry): Boolean = lock.withLock {
        val state = entry.state.value
        val enough = (state.size != null && state.have >= state.size) || state.have >= entry.wantBytes(state.size)
        if (enough) entry.job = null
        enough
    }

    /**
     * The error ladder: a 5xx or dropped connection retries the same link ([retryDelaysMs]); a dead
     * link (or one still failing) is dropped and a fresh one asked for. Only when there is none does
     * the download stop, and the player then falls back to streaming directly.
     */
    private suspend fun download(entry: Entry) {
        var url = resolveUrl(entry.trackId, false) ?: return fail(entry, "no link")
        var retries = 0
        var refreshed = false
        while (true) {
            if (stopIfEnough(entry)) {
                val state = entry.state.value
                if (state.size != null && state.have >= state.size) complete(entry)
                return
            }

            val status = try {
                fetch(entry, url)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                log("Download of ${entry.trackId} broke at ${entry.state.value.have}: ${e::class.simpleName}: ${e.message}")
                0
            }
            when {
                status in 200..299 -> {
                    retries = 0
                    refreshed = false
                }
                (status == 0 || status >= 500) && retries < retryDelaysMs.size -> delay(retryDelaysMs[retries++])
                else -> {
                    log("Link for ${entry.trackId} failed (status $status), asking for a fresh one")
                    invalidateUrl(entry.trackId, url)
                    val fresh = if (refreshed) null else resolveUrl(entry.trackId, true)
                    if (fresh.isNullOrBlank() || fresh == url) return fail(entry, "no working link")
                    url = fresh
                    refreshed = true
                    retries = 0
                }
            }
        }
    }

    /** One request from what is on disk on. Returns the HTTP status, after writing what arrived. */
    private suspend fun fetch(entry: Entry, url: String): Int {
        val from = entry.state.value.have
        return httpClient.prepareGet(url) { header(HttpHeaders.Range, "bytes=$from-") }.execute { response ->
            if (response.status.value >= 400) return@execute response.status.value
            val size = response.fileSize()
            val startsAt = if (response.status == HttpStatusCode.PartialContent) {
                response.headers[HttpHeaders.ContentRange]?.removePrefix("bytes")?.trim()?.substringBefore('-')?.toLongOrNull()
            } else {
                0L
            }
            val known = entry.state.value.size
            if (startsAt != from || (known != null && size != null && size != known)) {
                // Another file behind the link (source changed), or the host ignored the range: start over.
                log("Restarting download of ${entry.trackId}: file $known -> $size bytes, served from $startsAt for $from")
                fileSystem.openReadWrite(entry.file).use { it.resize(0) }
                entry.state.update {
                    State(size = size, contentType = response.contentTypeOrDefault(), generation = it.generation + 1)
                }
                if (startsAt != 0L) return@execute response.status.value
            } else {
                entry.state.update { it.copy(size = size ?: it.size, contentType = response.contentTypeOrDefault()) }
            }

            val body = response.bodyAsChannel()
            val buffer = ByteArray(COPY_BUFFER_BYTES)
            fileSystem.openReadWrite(entry.file).use { file ->
                while (true) {
                    val have = entry.state.value.have
                    // Read each time: a prefetch becomes a full download once the track plays.
                    if (have >= entry.wantBytes(entry.state.value.size)) break
                    val n = body.readAvailable(buffer, 0, buffer.size)
                    if (n < 0) break
                    if (n == 0) continue
                    file.write(have, buffer, 0, n)
                    entry.state.update { it.copy(have = have + n) }
                }
                file.flush()
            }
            val state = entry.state.value
            // A length the host never told is known once the body ends.
            if (state.size == null) entry.state.update { it.copy(size = it.have) }
            response.status.value
        }
    }

    private suspend fun complete(entry: Entry) {
        val state = entry.state.value
        val commit = lock.withLock { !entry.committed.also { entry.committed = true } }
        if (commit) {
            log("Session file of ${entry.trackId} complete (${state.have} bytes)")
            runCatching { onComplete(entry.trackId, entry.file, state.have, state.contentType) }
                .onFailure { log("Could not store ${entry.trackId} in the music cache: ${it.message}") }
        }
        evictOverLimit()
    }

    private suspend fun fail(entry: Entry, why: String) {
        log("Download of ${entry.trackId} stopped: $why")
        lock.withLock {
            entry.job = null
            entry.state.update { it.copy(failed = true) }
        }
    }

    /** Over the size limit, drops the least recently used files nobody is reading or downloading. */
    private suspend fun evictOverLimit() = lock.withLock {
        val limit = sizeLimitBytes()
        var total = entries.values.sumOf { it.state.value.have }
        val idle = entries.values
            .filter { it.readers == 0 && it.job == null }
            .sortedByDescending { it.lastUsed.elapsedNow() }
        for (entry in idle) {
            if (total <= limit) break
            total -= entry.state.value.have
            entries.remove(entry.trackId)
            runCatching { fileSystem.delete(entry.file) }
        }
    }

    private fun HttpResponse.fileSize(): Long? = when (status) {
        HttpStatusCode.PartialContent -> headers[HttpHeaders.ContentRange]?.substringAfterLast('/')?.trim()?.toLongOrNull()
        HttpStatusCode.OK -> headers[HttpHeaders.ContentLength]?.trim()?.toLongOrNull()
        else -> null
    }

    private fun HttpResponse.contentTypeOrDefault() = headers[HttpHeaders.ContentType] ?: "application/octet-stream"

    companion object {
        const val HEADER_SLACK_BYTES = 512L * 1024
        /** A seek this far past the downloaded part is streamed directly rather than waited for. */
        const val FAR_SEEK_BYTES = 2L * 1024 * 1024
        /** The player's read timeout is 30 s; answer (or hand over to direct streaming) well before. */
        const val FIRST_BYTES_TIMEOUT_MS = 20_000L
        const val COPY_BUFFER_BYTES = 64 * 1024
    }
}
