package com.piehost.piesocket.internal

import io.ktor.client.HttpClient
import io.ktor.client.plugins.websocket.webSocket
import io.ktor.websocket.Frame
import io.ktor.websocket.readBytes
import io.ktor.websocket.readText
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch

/** WebSockets over Ktor. Runs on [scope], so callbacks arrive on its dispatcher. */
internal class KtorTransport(
    private val client: HttpClient,
    private val scope: CoroutineScope,
) : Transport {

    override fun open(url: String, listener: SocketListener): PieWebSocket {
        val outbound = Channel<Frame>(Channel.UNLIMITED)
        var opened = false
        val job = scope.launch {
            var code: Int? = null
            var reason: String? = null
            var error: Throwable? = null
            try {
                client.webSocket(urlString = url) {
                    opened = true
                    listener.onOpen()
                    val sender = launch {
                        for (frame in outbound) {
                            send(frame)
                        }
                    }
                    try {
                        for (frame in incoming) {
                            when (frame) {
                                is Frame.Text -> listener.onText(frame.readText())
                                is Frame.Binary -> listener.onBinary(frame.readBytes())
                                else -> Unit
                            }
                        }
                        val cr = closeReason.await()
                        code = cr?.code?.toInt()
                        reason = cr?.message
                    } finally {
                        sender.cancel()
                    }
                }
            } catch (e: CancellationException) {
                // close(): still report the end below.
            } catch (e: Throwable) {
                error = e
            } finally {
                outbound.close()
                listener.onEnd(opened, code, reason, error)
            }
        }
        return object : PieWebSocket {
            override fun send(text: String) {
                outbound.trySend(Frame.Text(text))
            }

            override fun send(bytes: ByteArray) {
                outbound.trySend(Frame.Binary(true, bytes))
            }

            override fun close() {
                outbound.close()
                job.cancel()
            }
        }
    }
}
