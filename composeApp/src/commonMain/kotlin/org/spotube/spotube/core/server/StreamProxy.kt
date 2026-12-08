/*
 * Copyright (C) 2026 Kingkor Roy Tirtho and Spotube Contributors
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

package org.spotube.spotube.core.server

import org.spotube.plugin_interfaces.plugin_apis.audio.StreamProtocol
import org.spotube.plugin_interfaces.plugin_apis.metadata.track.MetadataTrack
import org.spotube.spotube.core.audioplayer.AudioPlayerQueue
import org.spotube.spotube.core.audioplayer.QueueEntry
import org.spotube.spotube.core.di.injectLogger
import io.ktor.client.HttpClient
import io.ktor.client.request.prepareRequest
import io.ktor.client.request.request
import io.ktor.client.statement.HttpResponse
import io.ktor.client.statement.bodyAsChannel
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.Headers
import io.ktor.http.HeadersBuilder
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import io.ktor.http.content.OutgoingContent
import io.ktor.http.decodeURLQueryComponent
import io.ktor.http.encodeURLParameter
import io.ktor.server.application.ApplicationCall
import io.ktor.server.response.respond
import io.ktor.util.cio.ChannelWriteException
import io.ktor.utils.io.ClosedByteChannelException
import io.ktor.utils.io.ClosedWriteChannelException
import io.ktor.utils.io.copyTo
import io.ktor.utils.io.readAvailable
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import okio.FileSystem
import okio.IOException
import okio.Path
import okio.Path.Companion.toPath
import okio.SYSTEM
import okio.buffer
import okio.use
import org.koin.core.component.KoinComponent
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.TimeSource

internal class StreamProxy(
    private val httpClient: HttpClient,
    private val streamingUrlRepository: StreamingUrlRepository,
    private val cacheManager: CacheManager,
    private val audioPlayerQueue: AudioPlayerQueue,
    private val isCachingEnabled: () -> Boolean,
    private val activePort: () -> Int?,
    private val scope: CoroutineScope,
    /** Where this session's downloads go (cleared at start); null streams everything directly. */
    sessionDir: Path? = null,
    sessionLimitBytes: () -> Long = { Long.MAX_VALUE }): KoinComponent {
    val logger by injectLogger<StreamProxy>()

    companion object {
        private const val HOST = "127.0.0.1"

        /** A 5xx or dropped connection is usually gone a moment later: same link 3 more times over ~15 s first. */
        internal val TRANSIENT_RETRY_DELAYS_MS = listOf(2_000L, 5_000L, 8_000L)

        /** On a GET of /stream/<id>: download only this many seconds of the track, answer at once (next-track prefetch). */
        const val PREFETCH_SECONDS_HEADER = "X-Spotube-Prefetch-Seconds"
    }

    private val sessionAudio = sessionDir?.let { dir ->
        SessionAudioCache(
            dir = dir,
            httpClient = httpClient,
            scope = scope,
            resolveUrl = { trackId, forceRefresh ->
                streamingUrlRepository.resolveStreamInfo(trackId, forceRefresh)
                    ?.takeIf { it.protocol == StreamProtocol.PROGRESSIVE }?.url
            },
            invalidateUrl = { trackId, url -> streamingUrlRepository.invalidateCachedStreamUrl(trackId, url) },
            sizeLimitBytes = sessionLimitBytes,
            onComplete = ::storeInMusicCache,
            log = { logger.i { "[Session] $it" } })
    }

    /**
     * Size of the file each track's link last served from its start. A later range request that
     * gets a different size is a different file (the link was replaced by another source), so its
     * bytes must not be spliced onto what the player already has.
     * shortcut: one entry per track played this session; bound it if sessions reach many thousands of tracks.
     */
    private val fileSizes = MutableStateFlow<Map<String, Long>>(emptyMap())

    private val fileSystem = FileSystem.SYSTEM
    private val streamingInProgress = mutableSetOf<String>()

    /** Tracks whose response is being written to the music cache right now: one writer per track. */
    private val cacheWriters = mutableSetOf<String>()
    private val streamingMutex = Mutex()

    private fun getTrackMetadata(trackId: String): MetadataTrack? {
        return audioPlayerQueue.queueFlow.value
            .filterIsInstance<QueueEntry.StreamingTrack>()
            .firstOrNull { it.track.id == trackId }
            ?.track
    }

    suspend fun handleStreamRequest(call: ApplicationCall, requestMethod: HttpMethod) {
        val trackId = call.parameters["trackId"]?.trim().orEmpty()
        if (trackId.isBlank()) {
            logger.w { "Rejecting /stream request with missing track id" }
            call.respond(HttpStatusCode.BadRequest, "Missing track id")
            return
        }

        logger.i {
            "[Req] $requestMethod /stream/$trackId from=${call.request.local.remoteHost} " +
                "version=${call.request.local.version} range=${call.request.headers[HttpHeaders.Range]} " +
                "ua=${call.request.headers[HttpHeaders.UserAgent]} " +
                "connection=${call.request.headers[HttpHeaders.Connection]} caching=${isCachingEnabled()}"
        }

        val cachedEntry = if (isCachingEnabled()) cacheManager.findCachedEntry(trackId) else null
        call.request.headers[PREFETCH_SECONDS_HEADER]?.toIntOrNull()?.let { seconds ->
            if (cachedEntry == null) sessionAudio?.prefetch(trackId, seconds, getTrackMetadata(trackId)?.durationMs ?: 0L)
            call.respond(HttpStatusCode.Accepted)
            return
        }
        if (cachedEntry == null && requestMethod == HttpMethod.Get && sessionAudio != null) {
            val rangeStart = call.request.headers[HttpHeaders.Range]?.let(::rangeRequestStart) ?: 0L
            val served = sessionAudio.serve(call, trackId, getTrackMetadata(trackId)?.durationMs ?: 0L) { size ->
                fileChanged(call, trackId, rangeStart, size)
            }
            if (served) return
            logger.d { "Track $trackId not served from the session download; streaming directly" }
        }

        if (isCachingEnabled()) {
            if (cachedEntry != null) {
                val (filePath, entry) = cachedEntry
                logger.d { "Serving track $trackId from cache" }
                when (requestMethod) {
                    HttpMethod.Head -> cacheManager.serveCacheHead(call, entry)
                    HttpMethod.Get -> cacheManager.serveCacheGet(call, filePath, entry)
                    else -> call.respond(HttpStatusCode.MethodNotAllowed)
                }
                return
            }

            val isFirstRequest = streamingMutex.withLock {
                if (trackId in streamingInProgress) {
                    false
                } else {
                    streamingInProgress.add(trackId)
                    true
                }
            }

            // A range that doesn't start at 0 (a seek, a crossfade tail) can't use a cache that isn't
            // complete yet, and must not wait for it.
            val startsAtZero = call.request.headers[HttpHeaders.Range]?.let { wholeFileRangeRequest(it) } ?: true
            if (!isFirstRequest && startsAtZero) {
                logger.d { "Track $trackId is being cached, waiting for cache" }
                var waited = 0
                while (waited < 30) {
                    delay(200.milliseconds)
                    waited++
                    val entry = cacheManager.findCachedEntry(trackId)
                    if (entry != null) {
                        val (filePath, e) = entry
                        logger.d { "Track $trackId became available from cache" }
                        when (requestMethod) {
                            HttpMethod.Head -> cacheManager.serveCacheHead(call, e)
                            HttpMethod.Get -> cacheManager.serveCacheGet(call, filePath, e)
                            else -> call.respond(HttpStatusCode.MethodNotAllowed)
                        }
                        return
                    }
                    // The caching request ended without committing (player disconnected or the
                    // source was switched); nothing left to wait for.
                    if (streamingMutex.withLock { trackId !in streamingInProgress }) break
                }
                logger.d { "No cache for track $trackId after waiting, falling through to upstream" }
            }

            try {
                doStreamFromUpstream(call, trackId, requestMethod)
            } finally {
                if (isFirstRequest) {
                    streamingMutex.withLock { streamingInProgress.remove(trackId) }
                }
            }
            return
        }

        doStreamFromUpstream(call, trackId, requestMethod)
    }

    private suspend fun doStreamFromUpstream(call: ApplicationCall, trackId: String, requestMethod: HttpMethod) {
        val resolveStart = TimeSource.Monotonic.markNow()
        val streamInfo = streamingUrlRepository.resolveStreamInfo(trackId)
        logger.i {
            "[Req] resolved stream for $trackId in ${resolveStart.elapsedNow()}: " +
                "protocol=${streamInfo?.protocol} codec=${streamInfo?.codec} container=${streamInfo?.container} " +
                "url=${streamInfo?.url?.take(120)}"
        }
        if (streamInfo == null) {
            logger.w { "Unable to resolve stream for track $trackId" }
            call.respond(HttpStatusCode.NotFound, "Unable to resolve stream for track $trackId")
            return
        }

        if (streamInfo.protocol != StreamProtocol.PROGRESSIVE) {
            val port = activePort() ?: 8080
            val manifestUrl = "http://$HOST:$port/manifest/${trackId}"
            logger.d { "Redirecting $trackId to manifest URL: $manifestUrl" }
            call.response.headers.append(HttpHeaders.Location, manifestUrl)
            call.respond(HttpStatusCode.Found)
            return
        }

        proxyStream(call, streamInfo.url, trackId, requestMethod)
    }

    suspend fun handleManifestRequest(call: ApplicationCall) {
        val trackId = call.parameters["trackId"]?.trim().orEmpty()
        if (trackId.isBlank()) {
            logger.w { "Rejecting /manifest request with missing track id" }
            call.respond(HttpStatusCode.BadRequest, "Missing track id")
            return
        }

        val streamInfo = streamingUrlRepository.resolveStreamInfo(trackId)
        if (streamInfo == null) {
            logger.w { "Unable to resolve stream for track $trackId" }
            call.respond(HttpStatusCode.NotFound, "Unable to resolve stream for track $trackId")
            return
        }

        if (streamInfo.protocol == StreamProtocol.PROGRESSIVE) {
            logger.w { "Track $trackId is not a manifest stream" }
            call.respond(HttpStatusCode.BadRequest, "Not a manifest stream")
            return
        }

        proxyManifest(call, streamInfo.url, trackId, streamInfo.protocol)
    }

    suspend fun handleSegmentRequest(call: ApplicationCall) {
        val trackId = call.parameters["trackId"]?.trim().orEmpty()
        val segmentUrl = call.parameters["url"]?.let { decodeUrl(it) }

        if (trackId.isBlank() || segmentUrl.isNullOrBlank()) {
            logger.w { "Rejecting /segment request with missing parameters" }
            call.respond(HttpStatusCode.BadRequest, "Missing track id or segment url")
            return
        }

        proxySegment(call, segmentUrl, trackId)
    }

    private suspend fun proxyManifest(
        call: ApplicationCall,
        manifestUrl: String,
        trackId: String,
        protocol: StreamProtocol
    ) {
        logger.d { "Proxying manifest for track $trackId ($protocol): $manifestUrl" }

        val response = runCatching {
            httpClient.request(manifestUrl) {
                method = HttpMethod.Get
                call.forwardRequestHeaderIfPresent(headers, HttpHeaders.Accept)
                call.forwardRequestHeaderIfPresent(headers, HttpHeaders.UserAgent)
            }
        }.getOrElse { throwable ->
            logger.w(throwable) { "Failed to fetch manifest for track $trackId" }
            call.respond(HttpStatusCode.BadGateway, "Failed to fetch manifest")
            return
        }

        if (response.status.value >= 400) {
            logger.w { "Manifest request failed for track $trackId with status ${response.status.value}" }
            call.respond(HttpStatusCode.BadGateway, "Failed to fetch manifest")
            return
        }

        val manifestText = response.bodyAsText()
        val port = activePort() ?: 8080
        val serverUrl = "http://$HOST:$port"
        val rewrittenManifest = when (protocol) {
            StreamProtocol.HLS -> rewriteHlsManifest(manifestText, manifestUrl, serverUrl, trackId)
            StreamProtocol.DASH -> rewriteDashManifest(manifestText, manifestUrl, serverUrl, trackId)
            else -> manifestText
        }

        val contentType = when (protocol) {
            StreamProtocol.HLS -> ContentType("application", "vnd.apple.mpegurl")
            StreamProtocol.DASH -> ContentType("application", "dash+xml")
            else -> ContentType.Application.OctetStream
        }

        call.respond(object : OutgoingContent.WriteChannelContent() {
            override val status: HttpStatusCode = HttpStatusCode.OK
            override val contentType: ContentType = contentType
            override val contentLength: Long = rewrittenManifest.encodeToByteArray().size.toLong()

            override suspend fun writeTo(channel: io.ktor.utils.io.ByteWriteChannel) {
                channel.writeFully(rewrittenManifest.encodeToByteArray())
            }
        })
    }

    private suspend fun proxySegment(
        call: ApplicationCall,
        segmentUrl: String,
        trackId: String
    ) {
        logger.d { "Proxying segment for track $trackId" }

        runCatching {
            httpClient.prepareRequest(segmentUrl) {
                method = HttpMethod.Get
                call.forwardRequestHeaderIfPresent(headers, HttpHeaders.Range)
                call.forwardRequestHeaderIfPresent(headers, HttpHeaders.Accept)
                call.forwardRequestHeaderIfPresent(headers, HttpHeaders.UserAgent)
            }.execute { response -> respondWithSegment(call, response, trackId) }
        }.onFailure { throwable ->
            if (throwable is CancellationException) throw throwable
            if (throwable.isClientDisconnect()) {
                logger.d { "Player closed the connection while streaming segment of track $trackId" }
                return
            }
            logger.w(throwable) { "Failed to fetch segment for track $trackId" }
            runCatching { call.respond(HttpStatusCode.BadGateway, "Failed to fetch segment") }
        }
    }

    private suspend fun respondWithSegment(call: ApplicationCall, response: HttpResponse, trackId: String) {

        if (response.status.value >= 400) {
            logger.w { "Segment request failed for track $trackId with status ${response.status.value}" }
            call.respond(HttpStatusCode.BadGateway, "Failed to fetch segment")
            return
        }

        val downstreamHeaders = upstreamHeadersToForward(response)
        val downstreamContentLength = downstreamHeaders[HttpHeaders.ContentLength]?.toLongOrNull()

        call.respond(object : OutgoingContent.WriteChannelContent() {
            override val status: HttpStatusCode = response.status
            override val headers: Headers = downstreamHeaders.passthroughForPlayer()
            override val contentLength: Long? = downstreamContentLength
            override val contentType: ContentType? =
                downstreamHeaders[HttpHeaders.ContentType]?.let(ContentType.Companion::parse)

            override suspend fun writeTo(channel: io.ktor.utils.io.ByteWriteChannel) {
                response.bodyAsChannel().copyTo(channel)
            }
        })
    }

    private suspend fun proxyStream(
        call: ApplicationCall,
        streamUrl: String,
        trackId: String,
        requestMethod: HttpMethod
    ) {
        logger.d { "Proxying stream for track $trackId using $requestMethod" }

        var currentUrl = streamUrl
        var attemptedRefresh = false
        var transientRetries = 0
        val upstreamStart = TimeSource.Monotonic.markNow()
        val rangeStart = call.request.headers[HttpHeaders.Range]?.let(::rangeRequestStart) ?: 0L

        // Error ladder: a brief failure retries the same link; a dead link (or one still failing
        // after the retries) is dropped and the plugin asked for a fresh one, once. Only when that
        // fails too does the player get the error.
        //
        // `request()` buffers the whole body before returning, which stalls the player until
        // the full track is downloaded. `execute {}` hands over the response as soon as headers
        // arrive so the body can be streamed.
        while (true) {
            var retryUrl: String? = null
            var retrySame = false
            var responding = false
            val failure = runCatching {
                httpClient.prepareRequest(currentUrl) {
                    method = requestMethod
                    call.forwardRequestHeaderIfPresent(headers, HttpHeaders.Range)
                    call.forwardRequestHeaderIfPresent(headers, HttpHeaders.IfRange)
                    call.forwardRequestHeaderIfPresent(headers, HttpHeaders.Accept)
                    call.forwardRequestHeaderIfPresent(headers, HttpHeaders.UserAgent)
                }.execute { response ->
                    logger.i {
                        "[Req] upstream headers for $trackId after ${upstreamStart.elapsedNow()}: " +
                            "status=${response.status} version=${response.version} " +
                            "headers=${response.headers.entries().joinToString { "${it.key}=${it.value}" }}"
                    }
                    if (response.status.value < 400) {
                        responding = true
                        val size = fileSize(response)
                        if (requestMethod == HttpMethod.Get && size != null && fileChanged(call, trackId, rangeStart, size)) return@execute
                        respondWithUpstream(call, response, trackId, requestMethod)
                        return@execute
                    }

                    val status = response.status.value
                    logger.w { "Upstream stream request failed for track $trackId with status $status" }
                    if (status >= 500 && transientRetries < TRANSIENT_RETRY_DELAYS_MS.size) {
                        retrySame = true
                        return@execute
                    }
                    retryUrl = refreshedUrl(trackId, currentUrl, attemptedRefresh)
                    if (retryUrl != null) return@execute
                    responding = true
                    respondWithUpstream(call, response, trackId, requestMethod)
                }
            }.exceptionOrNull()

            if (failure != null) {
                if (failure is CancellationException) throw failure
                if (failure.isClientDisconnect()) {
                    // Expected (skips, seeks, crossfade tails): no stack trace.
                    logger.d { "[Req] player closed the connection while streaming track $trackId" }
                    return
                }
                logger.w(failure) { "Failed to fetch upstream stream for track $trackId" }
                // Once bytes went out the player reconnects itself, with a range from where it stopped.
                if (responding) {
                    runCatching { call.respond(HttpStatusCode.BadGateway, "Failed to fetch upstream stream") }
                    return
                }
                if (transientRetries < TRANSIENT_RETRY_DELAYS_MS.size) {
                    retrySame = true
                } else {
                    retryUrl = refreshedUrl(trackId, currentUrl, attemptedRefresh)
                    if (retryUrl == null) {
                        runCatching { call.respond(HttpStatusCode.BadGateway, "Failed to fetch upstream stream") }
                        return
                    }
                }
            }

            if (retrySame) {
                val wait = TRANSIENT_RETRY_DELAYS_MS[transientRetries++]
                logger.d { "Retrying the same link for track $trackId in ${wait}ms (attempt $transientRetries)" }
                delay(wait)
                continue
            }
            val next = retryUrl ?: return
            logger.d { "Retrying stream for track $trackId using refreshed URL" }
            currentUrl = next
            attemptedRefresh = true
            transientRetries = 0
        }
    }

    /**
     * Records the size of the file a track's link serves from its start. A request resuming
     * mid-file that meets a different size gets 409 (answered here, returns true): the player
     * reloads the track at its position instead of splicing two files.
     */
    private suspend fun fileChanged(call: ApplicationCall, trackId: String, rangeStart: Long, size: Long): Boolean {
        val known = fileSizes.value[trackId]
        if (rangeStart > 0 && known != null && size != known) {
            logger.w { "Track $trackId now streams a different file ($known -> $size bytes); asking the player to reload it" }
            fileSizes.update { it - trackId }
            call.respond(HttpStatusCode.Conflict, "Stream changed, reload")
            return true
        }
        if (rangeStart == 0L) fileSizes.update { it + (trackId to size) }
        return false
    }

    /** A complete session download goes to the music cache (when on), as the proxy's own downloads do. */
    private suspend fun storeInMusicCache(trackId: String, file: Path, size: Long, contentType: String) {
        if (!isCachingEnabled() || cacheManager.findCachedEntry(trackId) != null) return
        val track = getTrackMetadata(trackId) ?: return
        val filename = cacheManager.resolveCacheFilename(track, contentType)
        val dir = cacheManager.resolveCacheDir()
        fileSystem.createDirectories(dir)
        val part = dir / "$filename.part".toPath()
        try {
            // Copied, not moved: the player may still be reading the session file.
            fileSystem.copy(file, part)
            fileSystem.atomicMove(part, dir / filename.toPath())
        } finally {
            if (fileSystem.exists(part)) fileSystem.delete(part)
        }
        cacheManager.commitCacheEntry(trackId = trackId, filename = filename, sizeBytes = size, contentType = contentType)
        runCatching { cacheManager.evictIfNeeded() }.onFailure { error -> logger.w(error) { "Audio cache eviction failed" } }
    }

    /** Drops the failed link and asks the plugin for a fresh one, once per request; null if there is none. */
    private suspend fun refreshedUrl(trackId: String, failedUrl: String, attemptedRefresh: Boolean): String? {
        streamingUrlRepository.invalidateCachedStreamUrl(trackId, failedUrl)
        if (attemptedRefresh) return null
        val refreshed = streamingUrlRepository.resolveStreamInfo(trackId, forceRefresh = true)?.url
        return refreshed?.takeIf { it.isNotBlank() && it != failedUrl }
    }

    /** The whole file's size: from Content-Range on a 206, Content-Length on a 200. */
    private fun fileSize(response: HttpResponse): Long? = when (response.status) {
        HttpStatusCode.PartialContent -> response.headers[HttpHeaders.ContentRange]?.substringAfterLast('/')?.trim()?.toLongOrNull()
        HttpStatusCode.OK -> response.headers[HttpHeaders.ContentLength]?.trim()?.toLongOrNull()
        else -> null
    }

    private suspend fun respondWithUpstream(
        call: ApplicationCall,
        upstream: HttpResponse,
        trackId: String,
        requestMethod: HttpMethod
    ) {
        if (upstream.status.value >= 400 && isCachingEnabled()) {
            val cachedEntry = cacheManager.findCachedEntry(trackId)
            if (cachedEntry != null) {
                val (filePath, entry) = cachedEntry
                logger.d { "Falling back to cache for track $trackId after upstream error" }
                if (requestMethod == HttpMethod.Get) {
                    cacheManager.serveCacheGet(call, filePath, entry)
                } else {
                    cacheManager.serveCacheHead(call, entry)
                }
                return
            }
        }

        val downstreamHeaders = upstreamHeadersToForward(upstream)
        val downstreamContentLength = downstreamHeaders[HttpHeaders.ContentLength]?.toLongOrNull()
        logger.v {
            "Proxy response headers for $trackId status=${upstream.status.value} " +
                    "contentType=${downstreamHeaders[HttpHeaders.ContentType]} " +
                    "contentLength=${downstreamHeaders[HttpHeaders.ContentLength]} " +
                    "contentRange=${downstreamHeaders[HttpHeaders.ContentRange]} " +
                    "acceptRanges=${downstreamHeaders[HttpHeaders.AcceptRanges]}"
        }

        if (requestMethod == HttpMethod.Head) {
            call.respond(object : OutgoingContent.NoContent() {
                override val status: HttpStatusCode = upstream.status
                override val headers: Headers = downstreamHeaders.passthroughForPlayer()
                override val contentLength: Long? = downstreamContentLength
            })
            return
        }

        // Only the whole track can be cached: a 200, or a 206 that covers every byte (players ask for
        // `Range: bytes=0-`, and YouTube answers that with a 206). Other partial responses are never stored.
        val wholeFileRangeTotal = if (upstream.status == HttpStatusCode.PartialContent) {
            wholeFileRangeTotal(downstreamHeaders[HttpHeaders.ContentRange])
        } else {
            null
        }
        val wantsCache = requestMethod == HttpMethod.Get && isCachingEnabled() &&
                (upstream.status == HttpStatusCode.OK || wholeFileRangeTotal != null)
        // Two responses writing one file corrupt it (a prefetch and the player's own request can
        // overlap): only the first writes, the other just streams.
        val doCache = wantsCache && streamingMutex.withLock { cacheWriters.add(trackId) }
        if (wantsCache && !doCache) logger.d { "Track $trackId is already being cached; streaming without caching" }
        val cacheTrack = if (doCache) getTrackMetadata(trackId) else null
        val cacheFilename = if (cacheTrack != null) {
            cacheManager.resolveCacheFilename(cacheTrack, downstreamHeaders[HttpHeaders.ContentType])
        } else {
            null
        }
        val trackIdForCache = trackId
        // Released by whichever finally runs first, and only once: a second release could drop
        // the claim of another request that took over the track in between.
        var writerReleased = false
        val releaseWriter: suspend () -> Unit = {
            if (doCache) streamingMutex.withLock {
                if (!writerReleased) {
                    writerReleased = true
                    cacheWriters.remove(trackIdForCache)
                }
            }
        }
        val expectedLength = downstreamContentLength ?: wholeFileRangeTotal
        val cacheContentType = downstreamHeaders[HttpHeaders.ContentType] ?: "application/octet-stream"

        try {
            call.respond(object : OutgoingContent.WriteChannelContent() {
                override val status: HttpStatusCode = upstream.status
                override val headers: Headers = downstreamHeaders.passthroughForPlayer()
                override val contentLength: Long? = downstreamContentLength
                override val contentType: ContentType? =
                    downstreamHeaders[HttpHeaders.ContentType]?.let(ContentType.Companion::parse)

                override suspend fun writeTo(channel: io.ktor.utils.io.ByteWriteChannel) {
                    try {
                        writeLogged(channel)
                    } finally {
                        releaseWriter()
                    }
                }

                private suspend fun writeLogged(channel: io.ktor.utils.io.ByteWriteChannel) {
                    val writeStart = TimeSource.Monotonic.markNow()
                    logger.i { "[Req] start writing body for $trackId status=${upstream.status} cache=${cacheFilename != null} expected=$expectedLength" }
                    try {
                        writeBody(channel)
                        logger.i { "[Req] finished writing body for $trackId in ${writeStart.elapsedNow()}" }
                    } catch (e: Throwable) {
                        if (e.isClientDisconnect()) {
                            logger.d { "[Req] body write for $trackId aborted after ${writeStart.elapsedNow()} (player closed connection)" }
                        } else {
                            logger.i(e) { "[Req] body write for $trackId aborted after ${writeStart.elapsedNow()}: ${e::class.simpleName}: ${e.message}" }
                        }
                        throw e
                    }
                }

                private suspend fun writeBody(channel: io.ktor.utils.io.ByteWriteChannel) {
                    if (cacheFilename == null) {
                        upstream.bodyAsChannel().copyTo(channel)
                        return
                    }

                    val cacheDirAndFile = runCatching {
                        val dir = cacheManager.resolveCacheDir()
                        fileSystem.createDirectories(dir)
                        // Written beside the final name and moved there once complete, so a cut-off download
                        // never replaces or truncates a cached file.
                        dir to (dir / "$cacheFilename.part".toPath())
                    }.onFailure { error ->
                        logger.w(error) { "Audio cache is unavailable; streaming without caching track $trackId" }
                    }.getOrNull()
                    val cacheFile = cacheDirAndFile?.second
                    val cacheSink = cacheFile?.let { path ->
                        runCatching { fileSystem.sink(path).buffer() }
                            .onFailure { error ->
                                logger.w(error) { "Could not open audio cache; streaming without caching track $trackId" }
                            }
                            .getOrNull()
                    }

                    var cacheWritable = cacheSink != null
                    var streamComplete = false
                    var totalBytes = 0L
                    var cacheCommitted = false
                    try {
                        val source = upstream.bodyAsChannel()
                        val buffer = ByteArray(64 * 1024)
                        while (true) {
                            val read = source.readAvailable(buffer, 0, buffer.size)
                            if (read < 0) {
                                streamComplete = true
                                break
                            }
                            if (read == 0) continue
                            channel.writeFully(buffer, 0, read)
                            channel.flush()
                            if (cacheWritable) {
                                try {
                                    cacheSink!!.write(buffer, 0, read)
                                } catch (error: Exception) {
                                    cacheWritable = false
                                    logger.w(error) { "Audio cache write failed; continuing playback for track $trackId" }
                                }
                            }
                            totalBytes += read
                        }
                    } finally {
                        try {
                            cacheSink?.close()
                        } catch (error: Exception) {
                            cacheWritable = false
                            logger.w(error) { "Audio cache close failed for track $trackId" }
                        }

                        if (streamComplete && cacheWritable &&
                            (expectedLength == null || expectedLength == totalBytes)
                        ) {
                            try {
                                fileSystem.atomicMove(cacheFile!!, cacheDirAndFile.first / cacheFilename.toPath())
                                cacheManager.commitCacheEntry(
                                    trackId = trackIdForCache,
                                    filename = cacheFilename,
                                    sizeBytes = totalBytes,
                                    contentType = cacheContentType)
                                cacheCommitted = true
                                scope.launch {
                                    runCatching { cacheManager.evictIfNeeded() }
                                        .onFailure { error -> logger.w(error) { "Audio cache eviction failed" } }
                                }
                            } catch (error: Exception) {
                                logger.w(error) { "Could not index cached audio for track $trackId" }
                            }
                        }

                        // Cache storage is optional: discard partial/unindexed files without failing playback.
                        if (!cacheCommitted && cacheFile != null) {
                            runCatching {
                                if (fileSystem.exists(cacheFile)) fileSystem.delete(cacheFile)
                            }.onFailure { error -> logger.w(error) { "Could not remove partial cache for track $trackId" } }
                        }
                    }
                }
            })
        } finally {
            releaseWriter()
        }
    }

    private fun rewriteHlsManifest(
        manifest: String,
        baseUrl: String,
        serverUrl: String,
        trackId: String
    ): String {
        val manifestBase = baseUrl.substringBeforeLast('/')
        val lines = manifest.lines()
        val rewritten = lines.map { line ->
            when {
                line.isBlank() || line.startsWith("#") -> line
                line.startsWith("http") -> {
                    "${serverUrl}/segment/${trackId}?url=${encodeUrl(line)}"
                }
                else -> {
                    val absoluteUrl = if (line.startsWith("/")) {
                        val urlBase =
                            baseUrl.substringBefore("://") + "://" + baseUrl.substringAfter("://")
                                .substringBefore('/')
                        "$urlBase$line"
                    } else {
                        "$manifestBase/$line"
                    }
                    "${serverUrl}/segment/${trackId}?url=${encodeUrl(absoluteUrl)}"
                }
            }
        }
        return rewritten.joinToString("\n")
    }

    private fun rewriteDashManifest(
        manifest: String,
        baseUrl: String,
        serverUrl: String,
        trackId: String
    ): String {
        val manifestBase = baseUrl.substringBeforeLast('/')
        var rewritten = manifest

        val urlRegex = Regex("""(BaseURL|SegmentURL|Location)>([^<]+)""")
        rewritten = urlRegex.replace(rewritten) { match ->
            val tag = match.groupValues[1]
            val url = match.groupValues[2]
            val absoluteUrl = if (url.startsWith("http")) url else "$manifestBase/$url"
            "$tag>${serverUrl}/segment/${trackId}?url=${encodeUrl(absoluteUrl)}"
        }

        val srcRegex = Regex("""src="([^"]+)"""")
        rewritten = srcRegex.replace(rewritten) { match ->
            val url = match.groupValues[1]
            val absoluteUrl = if (url.startsWith("http")) url else "$manifestBase/$url"
            """src="${serverUrl}/segment/${trackId}?url=${encodeUrl(absoluteUrl)}"""
        }

        return rewritten
    }

    /**
     * True when the failure came from writing to the player's socket (seek, skip or stop closes
     * it mid-stream), as opposed to a failure fetching from upstream.
     */
    private fun Throwable.isClientDisconnect(): Boolean =
        generateSequence(this) { it.cause }.take(10).any {
            it is ChannelWriteException || it is ClosedWriteChannelException || it is ClosedByteChannelException ||
                (it is IOException && it.message?.contains("Broken pipe", ignoreCase = true) == true)
        }

    private fun encodeUrl(url: String): String = url.encodeURLParameter()
    private fun decodeUrl(encoded: String): String = encoded.decodeURLQueryComponent()

    private fun ApplicationCall.forwardRequestHeaderIfPresent(
        builder: HeadersBuilder,
        headerName: String
    ) {
        request.headers.getAll(headerName)?.forEach { value ->
            builder.append(headerName, value)
        }
    }

    private fun upstreamHeadersToForward(upstream: HttpResponse): Headers {
        return HeadersBuilder().apply {
            upstream.headers.forEach { name, values ->
                values.forEach { value -> append(name, value) }
            }
        }.build()
    }

}

private val PLAYER_PASSTHROUGH_HEADERS = listOf(
    HttpHeaders.ContentRange,
    HttpHeaders.AcceptRanges,
    HttpHeaders.ETag,
    HttpHeaders.LastModified,
)

/**
 * The upstream headers a player actually needs. Copying them all makes Ktor emit duplicate
 * Content-Length/Content-Type (also set through the OutgoingContent) and forwards hop-by-hop
 * headers like `Connection: keep-alive`, which VLC rejects by closing the socket right after
 * the response headers. Content-Range and Accept-Ranges must stay: without them the player
 * treats a 206 as invalid and the stream as unseekable, and e.g. WebM can't be demuxed.
 */
internal fun Headers.passthroughForPlayer(): Headers {
    val upstream = this
    return HeadersBuilder().apply {
        PLAYER_PASSTHROUGH_HEADERS.forEach { name ->
            upstream.getAll(name)?.forEach { value -> append(name, value) }
        }
    }.build()
}

/**
 * The file size if [contentRange] covers the whole file (`bytes 0-(n-1)/n`, the answer to
 * `Range: bytes=0-`), else null: such a 206 carries the complete track and can be cached.
 */
internal fun wholeFileRangeTotal(contentRange: String?): Long? {
    val match = Regex("""bytes\s+0-(\d+)/(\d+)""", RegexOption.IGNORE_CASE)
        .matchEntire(contentRange?.trim() ?: return null) ?: return null
    val end = match.groupValues[1].toLongOrNull() ?: return null
    val total = match.groupValues[2].toLongOrNull() ?: return null
    return total.takeIf { it > 0 && end == it - 1 }
}

/** Whether a `Range` request header asks for the file from its first byte (`bytes=0-...`). */
/** First byte asked for by a `bytes=N-…` range; null for anything else (suffix or multiple ranges). */
internal fun rangeRequestStart(range: String): Long? =
    range.trim().removePrefix("bytes=").takeIf { ',' !in it }?.substringBefore('-')?.trim()?.toLongOrNull()

internal fun wholeFileRangeRequest(range: String): Boolean =
    range.trim().removePrefix("bytes=").trim().startsWith("0-")
