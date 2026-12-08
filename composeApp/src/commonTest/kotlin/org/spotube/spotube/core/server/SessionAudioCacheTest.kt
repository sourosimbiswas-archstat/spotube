package org.spotube.spotube.core.server

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.MockRequestHandleScope
import io.ktor.client.engine.mock.respond
import io.ktor.client.request.HttpRequestData
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import okio.FileSystem
import okio.Path
import okio.SYSTEM
import kotlin.random.Random
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class SessionAudioCacheTest {
    private val fs = FileSystem.SYSTEM
    private val dir = FileSystem.SYSTEM_TEMPORARY_DIRECTORY / "session-audio-test-${Random.nextLong().toULong()}"
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

    @AfterTest
    fun cleanup() {
        scope.cancel()
        fs.deleteRecursively(dir)
    }

    private val fileA = Random(1).nextBytes(3_000_000)
    private val fileB = Random(2).nextBytes(250_000)

    /** Serves [file] honouring `Range: bytes=N-` the way real hosts do. */
    private fun MockRequestHandleScope.serveRange(request: HttpRequestData, file: ByteArray) =
        request.headers[HttpHeaders.Range]!!.removePrefix("bytes=").substringBefore('-').toInt().let { from ->
            respond(
                file.copyOfRange(from, file.size), HttpStatusCode.PartialContent,
                headersOf(
                    HttpHeaders.ContentRange to listOf("bytes $from-${file.size - 1}/${file.size}"),
                    HttpHeaders.ContentType to listOf("audio/flac")))
        }

    private class Links(var url: String, val fresh: String? = null) {
        val invalidated = mutableListOf<String>()
        var refreshes = 0
    }

    private fun cache(client: HttpClient, links: Links, onComplete: CompletableDeferred<ByteArray>? = null) = SessionAudioCache(
        dir = dir,
        httpClient = client,
        scope = scope,
        resolveUrl = { _, force ->
            if (force) { links.refreshes++; links.fresh?.also { links.url = it } } else links.url
        },
        invalidateUrl = { _, url -> links.invalidated += url },
        sizeLimitBytes = { Long.MAX_VALUE },
        onComplete = { _, file, _, _ -> onComplete?.complete(fs.read(file) { readByteArray() }) },
        retryDelaysMs = listOf(1, 1, 1))

    private suspend fun waitFor(condition: () -> Boolean) = withTimeout(10_000) { while (!condition()) delay(10) }

    private fun onDisk(): Long = fs.list(dir).sumOf { fs.metadata(it).size ?: 0 }

    @Test
    fun `server errors retry the same link until the file is whole`() = runTest {
        withContext(Dispatchers.Default) {
            var calls = 0
            val client = HttpClient(MockEngine { request ->
                if (++calls <= 2) respond("busy", HttpStatusCode.ServiceUnavailable) else serveRange(request, fileA)
            })
            val links = Links("https://host/a.flac")
            val done = CompletableDeferred<ByteArray>()
            cache(client, links, done).prefetch("t1", seconds = 1_000, durationMs = 200_000)

            assertContentEquals(fileA, withTimeout(10_000) { done.await() })
            assertEquals(3, calls)
            assertTrue(links.invalidated.isEmpty(), "a 5xx must not throw the link away")
        }
    }

    @Test
    fun `a dead link is replaced by a fresh one`() = runTest {
        withContext(Dispatchers.Default) {
            val client = HttpClient(MockEngine { request ->
                if (request.url.toString().endsWith("old.flac")) respond("gone", HttpStatusCode.Forbidden) else serveRange(request, fileA)
            })
            val links = Links("https://host/old.flac", fresh = "https://host/new.flac")
            val done = CompletableDeferred<ByteArray>()
            cache(client, links, done).prefetch("t1", seconds = 1_000, durationMs = 200_000)

            assertContentEquals(fileA, withTimeout(10_000) { done.await() })
            assertEquals(listOf("https://host/old.flac"), links.invalidated)
            assertEquals(1, links.refreshes)
        }
    }

    @Test
    fun `prefetch stops after the first seconds and resumes from there`() = runTest {
        withContext(Dispatchers.Default) {
            val ranges = mutableListOf<String>()
            val client = HttpClient(MockEngine { request ->
                ranges += request.headers[HttpHeaders.Range]!!
                serveRange(request, fileA)
            })
            val done = CompletableDeferred<ByteArray>()
            val cache = cache(client, Links("https://host/a.flac"), done)

            // 20 s of a 300 s track: 1/15 of the file plus the header allowance, capped at the file.
            cache.prefetch("t1", seconds = 20, durationMs = 300_000)
            val want = minOf(fileA.size.toLong(), fileA.size / 15L + SessionAudioCache.HEADER_SLACK_BYTES)
            waitFor { onDisk() >= want }
            if (want < fileA.size) {
                delay(100)
                assertTrue(onDisk() < fileA.size, "prefetch must not download the whole track")
            }

            cache.prefetch("t1", seconds = 1_000, durationMs = 300_000)
            assertContentEquals(fileA, withTimeout(10_000) { done.await() })
            assertEquals("bytes=0-", ranges.first())
        }
    }

    @Test
    fun `a link now serving another file restarts the download from zero`() = runTest {
        withContext(Dispatchers.Default) {
            val client = HttpClient(MockEngine { request ->
                when {
                    request.url.toString().endsWith("a.flac") && request.headers[HttpHeaders.Range] == "bytes=0-" ->
                        // Cut short: only the first part of file A arrives.
                        respond(
                            fileA.copyOfRange(0, 100_000), HttpStatusCode.PartialContent,
                            headersOf(HttpHeaders.ContentRange, "bytes 0-${fileA.size - 1}/${fileA.size}"))
                    request.url.toString().endsWith("a.flac") -> respond("gone", HttpStatusCode.NotFound)
                    else -> serveRange(request, fileB)
                }
            })
            val links = Links("https://host/a.flac", fresh = "https://host/b.flac")
            val done = CompletableDeferred<ByteArray>()
            cache(client, links, done).prefetch("t1", seconds = 1_000, durationMs = 200_000)

            // Never A's first 100 kB followed by B's bytes: all of B, from its start.
            assertContentEquals(fileB, withTimeout(10_000) { done.await() })
        }
    }
}
