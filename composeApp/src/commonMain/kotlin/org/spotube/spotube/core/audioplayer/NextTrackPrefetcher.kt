package org.spotube.spotube.core.audioplayer

import io.ktor.client.request.header
import io.ktor.client.request.prepareGet
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.filterNotNull
import kotlinx.coroutines.launch
import org.koin.core.component.KoinComponent
import org.spotube.spotube.core.audioplayer.crossfade.naturalNextIndex
import org.spotube.spotube.core.di.injectLogger
import org.spotube.spotube.core.network.HttpClientFactory
import org.spotube.spotube.core.server.StreamProxy

/**
 * Whenever the current track changes, asks the stream proxy to download the first
 * [PREFETCH_SECONDS] of the next one, so it starts at once (user choice: about 20 s). Right away,
 * not after a delay: someone skipping through tracks gets each next one buffered too.
 */
class NextTrackPrefetcher(
    audioPlayer: AudioPlayerInterface,
    private val httpClients: HttpClientFactory,
    private val scope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)) : KoinComponent {
    private val log by injectLogger<NextTrackPrefetcher>()

    init {
        scope.launch {
            combine(audioPlayer.currentMediaItemFlow, audioPlayer.playlistFlow, audioPlayer.loopStateFlow) { current, playlist, loop ->
                naturalNextIndex(playlist, current, loop)?.let { playlist.getOrNull(it)?.url }
            }.filterNotNull().distinctUntilChanged().collect { url ->
                if ("/stream/" in url) prefetch(url)
            }
        }
    }

    private suspend fun prefetch(url: String) {
        try {
            httpClients.default.prepareGet(url) {
                header(StreamProxy.PREFETCH_SECONDS_HEADER, PREFETCH_SECONDS.toString())
            }.execute { }
            log.d { "Asked for the first ${PREFETCH_SECONDS}s of $url" }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.d { "Prefetch of $url not started: ${e.message}" }
        }
    }

    companion object {
        const val PREFETCH_SECONDS = 20
    }
}
