package com.piehost.piesocket.internal

import com.piehost.piesocket.Channel
import com.piehost.piesocket.PieSocket
import com.piehost.piesocket.PieSocketException
import com.piehost.piesocket.str
import kotlin.io.encoding.Base64
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Job
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull

/**
 * One WebSocket shared by many channels (protocol v4).
 *
 * The channel in the connect URL is the primary: its lifecycle is the socket's.
 * Others subscribe with `system::subscribe` frames; outbound frames for them carry
 * `system::channel`, and inbound frames are routed by `system::channel` /
 * `data.channel`. Serial context only.
 */
internal class Connection(
    private val client: PieSocket,
    private var endpoint: String,
    var primaryChannelId: String,
) {
    val channels = LinkedHashMap<String, Channel>()

    private class Pending(val deferred: CompletableDeferred<JsonObject?>, val params: JsonObject?)

    private val pending = HashMap<String, Pending>()
    private val memberRequests = HashMap<String, MutableList<CompletableDeferred<Unit>>>()

    var connected = false
        private set
    var shouldReconnect = false
        private set
    private var migrating = false
    private var openedOnce = false
    private var firstConnectFailed = false
    private val backoff = Backoff()
    private var retry: Job? = null
    private var socket: PieWebSocket? = null

    /** Settles the first subscribe(). */
    val firstConnect = CompletableDeferred<Unit>()

    fun isPrimary(channelId: String) = channelId == primaryChannelId

    fun connect() {
        var mine: PieWebSocket? = null
        mine = client.transport.open(endpoint, object : SocketListener {
            override fun onOpen() = client.post { if (socket === mine) onOpened() }
            override fun onText(text: String) = client.post { if (socket === mine) handleText(text) }
            override fun onBinary(bytes: ByteArray) = client.post {
                if (socket === mine) channels[primaryChannelId]?.dispatchBinary(bytes)
            }

            override fun onEnd(opened: Boolean, code: Int?, reason: String?, error: Throwable?) = client.post {
                if (socket === mine) onEnded(error)
            }
        })
        socket = mine
    }

    fun attachChannel(channelId: String, channel: Channel) {
        channels[channelId] = channel
    }

    fun detachChannel(channelId: String) {
        channels.remove(channelId)
        settleMembers(channelId, PieSocketException("Channel detached"))
    }

    // ===== Outbound =====

    private fun sendControl(event: String, data: JsonObject) {
        socket?.send(buildJsonObject {
            put("event", JsonPrimitive(event))
            put("data", data)
        }.toString())
    }

    fun sendJson(channelId: String, json: JsonObject) {
        val payload = if (isPrimary(channelId)) json else JsonObject(json + ("system::channel" to JsonPrimitive(channelId)))
        socket?.send(payload.toString())
    }

    fun sendText(channelId: String, text: String) {
        if (!isPrimary(channelId)) {
            val obj = runCatching { Json.parseToJsonElement(text) as? JsonObject }.getOrNull()
            if (obj != null) {
                sendJson(channelId, obj)
                return
            }
        }
        socket?.send(text)
    }

    /** A raw binary frame always lands on the primary, so other channels wrap it in JSON. */
    fun sendBinary(channelId: String, bytes: ByteArray) {
        if (isPrimary(channelId)) {
            socket?.send(bytes)
            return
        }
        socket?.send(buildJsonObject {
            put("event", JsonPrimitive(PIE_BINARY_EVENT))
            put("system::channel", JsonPrimitive(channelId))
            put("data", JsonPrimitive(Base64.encode(bytes)))
        }.toString())
    }

    // ===== Subscription control (suspend, serial context) =====

    suspend fun subscribeChannel(channelId: String, params: JsonObject) {
        val d = CompletableDeferred<JsonObject?>()
        pending[channelId] = Pending(d, params)
        if (connected) sendControl("system::subscribe", params)
        // Otherwise onOpened() replays it.
        try {
            withTimeout(CONTROL_TIMEOUT_MS) { d.await() }
        } catch (e: TimeoutCancellationException) {
            pending.remove(channelId)
            throw PieSocketException("system::subscribe timed out for \"$channelId\"", "SubscribeTimeout")
        }
    }

    suspend fun unsubscribeChannel(channelId: String) {
        if (isPrimary(channelId)) return
        val d = CompletableDeferred<JsonObject?>()
        pending[channelId] = Pending(d, null)
        sendControl("system::unsubscribe", buildJsonObject { put("channel", JsonPrimitive(channelId)) })
        try {
            withTimeout(CONTROL_TIMEOUT_MS) { d.await() }
        } catch (e: TimeoutCancellationException) {
            pending.remove(channelId)
        } catch (e: PieSocketException) {
            // Already gone on the server.
        }
    }

    suspend fun requestMembers(channelId: String) {
        val d = CompletableDeferred<Unit>()
        memberRequests.getOrPut(channelId) { mutableListOf() }.add(d)
        sendControl("system::get_members", buildJsonObject { put("channel", JsonPrimitive(channelId)) })
        try {
            withTimeout(CONTROL_TIMEOUT_MS) { d.await() }
        } catch (e: TimeoutCancellationException) {
            memberRequests[channelId]?.remove(d)
            throw PieSocketException("system::get_members timed out for \"$channelId\"", "MembersTimeout")
        }
    }

    /** Reopen with [newPrimaryId] as primary, keeping every other channel. */
    fun migratePrimary(newPrimaryId: String, newEndpoint: String) {
        migrating = true
        retry?.cancel()
        backoff.reset()
        val old = socket
        socket = null
        old?.close()
        primaryChannelId = newPrimaryId
        // Subscribed through the URL now, not a control frame.
        channels[newPrimaryId]?.subscribeParams = null
        connected = false
        endpoint = newEndpoint
        connect()
        migrating = false
    }

    fun close() {
        shouldReconnect = false
        retry?.cancel()
        val s = socket
        socket = null
        connected = false
        s?.close()
    }

    // ===== Socket events =====

    private fun onOpened() {
        connected = true
        shouldReconnect = true
        backoff.reset()
        // Replay secondary subscriptions (reconnect, primary migration).
        channels.forEach { (id, ch) ->
            if (!isPrimary(id)) ch.subscribeParams?.let { sendControl("system::subscribe", it) }
        }
        pending.forEach { (_, p) -> p.params?.let { sendControl("system::subscribe", it) } }
        if (!openedOnce) {
            openedOnce = true
            firstConnect.complete(Unit)
        }
        channels[primaryChannelId]?.fireLifecycle("open", null)
    }

    private fun handleText(text: String) {
        val msg = runCatching { Json.parseToJsonElement(text) as? JsonObject }.getOrNull()
        if (msg == null) {
            channels[primaryChannelId]?.dispatchText(text)
            return
        }
        // Fatal server error (bad jwt, unknown key): stop reconnecting.
        if (isFatal(msg["error"])) {
            shouldReconnect = false
            retry?.cancel()
        }
        val event = msg.str("event")
        val data = msg["data"] as? JsonObject
        when (event) {
            "system::subscribe_success", "system::subscribe_error",
            "system::unsubscribe_success", "system::unsubscribe_error" -> {
                val id = data?.str("channel") ?: return
                val p = pending.remove(id) ?: return
                if (event.endsWith("_success")) {
                    p.deferred.complete(data)
                } else {
                    p.deferred.completeExceptionally(
                        PieSocketException(data.str("error") ?: event, "SubscribeError"),
                    )
                }
                return
            }

            "system::member_list_error" -> {
                val id = data?.str("channel") ?: primaryChannelId
                settleMembers(id, PieSocketException(data?.str("error") ?: "Could not fetch members"))
                return
            }
        }
        val channelId = msg.str("system::channel") ?: data?.str("channel") ?: primaryChannelId
        val channel = channels[channelId] ?: channels[primaryChannelId] ?: return
        channel.handleFrame(msg, text)
        channel.fireLifecycle("message", null)
        if (event == "system::member_list") settleMembers(channelId, null)
    }

    private fun isFatal(e: JsonElement?): Boolean {
        if (e == null || e is JsonNull) return false
        val p = e as? JsonPrimitive ?: return true
        return !p.contentOrNull.isNullOrEmpty() && p.contentOrNull != "false"
    }

    private fun settleMembers(channelId: String, error: Throwable?) {
        val list = memberRequests.remove(channelId) ?: return
        list.forEach { if (error == null) it.complete(Unit) else it.completeExceptionally(error) }
    }

    private fun onEnded(error: Throwable?) {
        socket = null
        connected = false
        // Only the first connect settles subscribe(); later failures retry.
        if (!openedOnce && !firstConnectFailed) {
            firstConnectFailed = true
            firstConnect.completeExceptionally(
                PieSocketException("Failed to make websocket connection", "ConnectError", error),
            )
        }
        channels.values.forEach {
            if (error != null) it.fireLifecycle("error", null)
            it.fireLifecycle("close", null)
        }
        if (shouldReconnect && !migrating && client.options.autoReconnect) {
            val wait = backoff.next()
            client.logger.log("reconnecting in ${wait}ms")
            retry?.cancel()
            retry = client.scope.launch(client.serial) {
                delay(wait)
                if (shouldReconnect && !migrating && socket == null) connect()
            }
        }
    }
}
