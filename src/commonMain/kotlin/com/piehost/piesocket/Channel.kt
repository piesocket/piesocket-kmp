package com.piehost.piesocket

import com.piehost.piesocket.internal.Backoff
import com.piehost.piesocket.internal.Connection
import com.piehost.piesocket.internal.PIE_BINARY_EVENT
import com.piehost.piesocket.internal.PieWebSocket
import com.piehost.piesocket.internal.SocketListener
import com.piehost.piesocket.internal.toJsonElement
import kotlin.concurrent.atomics.AtomicReference
import kotlin.concurrent.atomics.ExperimentalAtomicApi
import kotlin.io.encoding.Base64
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonPrimitive

/**
 * A subscribed channel. Get one from [PieSocket.subscribe].
 */
@OptIn(ExperimentalAtomicApi::class)
class Channel internal constructor(
    /** Channel name. */
    val channelId: String,
    private val client: PieSocket,
) {
    /** This connection's id on the channel (presence member uuid). */
    var uuid: String = ""
        internal set

    // v4: the shared connection. v3: this channel's own socket.
    internal var hub: Connection? = null
    internal var v3: V3Link? = null

    // v4 subscribe frame for this channel (null while it is the primary).
    internal var subscribeParams: JsonObject? = null

    /** Token this channel subscribed with, reused if it becomes primary. */
    internal var jwt: String? = null

    private class Entry(val callback: (PieEvent) -> Unit)

    private val listeners = AtomicReference<Map<String, (PieEvent) -> Unit>>(emptyMap())
    private val extraListeners = AtomicReference<Map<String, List<Entry>>>(emptyMap())
    private val lifecycle = AtomicReference<Map<String, (PieEvent?) -> Unit>>(emptyMap())

    private val _members = MutableStateFlow<List<Member>>(emptyList())

    /** Presence members (needs presence on). */
    val members: List<Member> get() = _members.value

    /** Presence members as a flow. */
    val membersFlow: StateFlow<List<Member>> = _members.asStateFlow()

    private val _events = MutableSharedFlow<PieEvent>(extraBufferCapacity = 256)

    /** Every event on this channel, as a flow. */
    val events: SharedFlow<PieEvent> = _events.asSharedFlow()

    // ===== Listeners =====

    /** Listen to an event (`*` for all). One callback per event: a new one replaces it. */
    fun listen(event: String, callback: (PieEvent) -> Unit) {
        update(listeners) { it + (event to callback) }
    }

    /** Add a listener next to any others for the same event (`*` for all). */
    fun addListener(event: String, callback: (PieEvent) -> Unit): ListenerHandle {
        val entry = Entry(callback)
        update(extraListeners) { it + (event to ((it[event] ?: emptyList()) + entry)) }
        return ListenerHandle {
            update(extraListeners) { m ->
                val rest = (m[event] ?: emptyList()).filter { e -> e !== entry }
                if (rest.isEmpty()) m - event else m + (event to rest)
            }
        }
    }

    /** Connection lifecycle: `open`, `close`, `error`, `message`. One callback per name. */
    fun on(name: String, callback: (PieEvent?) -> Unit) {
        update(lifecycle) { it + (name to callback) }
    }

    private fun <T> update(ref: AtomicReference<T>, fn: (T) -> T) {
        while (true) {
            val cur = ref.load()
            if (ref.compareAndSet(cur, fn(cur))) return
        }
    }

    // ===== Sending =====

    /**
     * Publish an event to everyone on the channel. [data] and [meta] can be
     * JsonElement or plain values (maps, lists, strings, numbers, booleans).
     */
    fun publish(event: String, data: Any? = null, meta: Any? = null) {
        val payload = buildJsonObject {
            put("event", JsonPrimitive(event))
            put("data", toJsonElement(data))
            if (meta != null) put("meta", toJsonElement(meta))
        }
        sendFrame(payload)
    }

    /** Send a raw JSON frame (e.g. with a top-level `system::to` for direct messages). */
    fun send(json: JsonObject) = sendFrame(json)

    /** Send raw text as-is. */
    fun send(text: String) {
        client.post {
            val h = hub
            if (h != null) h.sendText(channelId, text) else v3?.send(text)
        }
    }

    /** Send binary. Receivers get a `system::binary` event with [PieEvent.bytes]. */
    fun send(bytes: ByteArray) {
        client.post {
            val h = hub
            if (h != null) h.sendBinary(channelId, bytes) else v3?.send(bytes)
        }
    }

    private fun sendFrame(json: JsonObject) {
        client.post {
            val h = hub
            if (h != null) h.sendJson(channelId, json) else v3?.send(json.toString())
        }
    }

    // ===== Presence =====

    /** Re-sync [members] from the server (v4). */
    suspend fun refreshMembers(): List<Member> {
        val h = hub ?: return members
        return withContext(client.serial) { h.requestMembers(channelId) }.let { members }
    }

    fun getMemberByUUID(uuid: String): Member? = members.firstOrNull { it.uuid == uuid }

    fun getCurrentMember(): Member? = getMemberByUUID(uuid)

    // ===== Inbound (serial context) =====

    internal fun dispatchText(text: String) {
        val msg = try {
            Json.parseToJsonElement(text) as? JsonObject
        } catch (e: Exception) {
            null
        }
        if (msg != null) {
            handleFrame(msg, text)
        }
        fireLifecycle("message", PieEvent("message", msg, null, raw = text))
    }

    internal fun dispatchBinary(bytes: ByteArray) {
        deliver(PieEvent("system::binary", null, null, bytes = bytes))
    }

    internal fun handleFrame(msg: JsonObject, raw: String?) {
        val error = msg["error"]
        if (error != null && error !is JsonNull && (error as? JsonPrimitive)?.contentOrNull?.isNotEmpty() != false) {
            v3?.shouldReconnect = false
        }
        val event = (msg["event"] as? JsonPrimitive)?.contentOrNull ?: return
        if (event == "system::binary" || event == PIE_BINARY_EVENT) {
            val b64 = (msg["data"] as? JsonPrimitive)?.contentOrNull
            val bytes = b64?.let { runCatching { Base64.decode(it) }.getOrNull() }
            deliver(PieEvent("system::binary", null, msg["meta"], bytes = bytes, raw = raw))
            return
        }
        handlePresence(event, msg["data"])
        deliver(PieEvent(event, msg["data"], msg["meta"], raw = raw))
    }

    private fun handlePresence(event: String, data: JsonElement?) {
        val delta = client.options.version == 4
        val obj = data as? JsonObject
        val listEvent = if (delta) "system::member_list" else "system:member_list"
        val joinedEvent = if (delta) "system::member_joined" else "system:member_joined"
        val leftEvent = if (delta) "system::member_left" else "system:member_left"
        when (event) {
            listEvent -> _members.value = parseMembers(obj?.get("members"))
            joinedEvent -> if (delta) addMember(obj?.get("member")) else _members.value = parseMembers(obj?.get("members"))
            leftEvent -> if (delta) removeMember(obj?.get("member")) else _members.value = parseMembers(obj?.get("members"))
        }
    }

    private fun parseMembers(el: JsonElement?): List<Member> =
        (el as? JsonArray)?.map { toMember(it) } ?: emptyList()

    private fun toMember(el: JsonElement): Member {
        val o = el as? JsonObject
        val uuid = (o?.get("uuid") as? JsonPrimitive)?.contentOrNull
        val user = o?.get("user")?.let { u -> (u as? JsonPrimitive)?.contentOrNull ?: u.toString() }
            ?: (el as? JsonPrimitive)?.contentOrNull
        return Member(uuid, user, el)
    }

    private fun memberKey(m: Member) = m.uuid?.let { "uuid:$it" } ?: "raw:${m.raw}"

    private fun addMember(el: JsonElement?) {
        if (el == null || el is JsonNull) return
        val m = toMember(el)
        if (_members.value.none { memberKey(it) == memberKey(m) }) {
            _members.value = _members.value + m
        }
    }

    private fun removeMember(el: JsonElement?) {
        if (el == null || el is JsonNull) return
        val key = memberKey(toMember(el))
        _members.value = _members.value.filter { memberKey(it) != key }
    }

    private fun deliver(e: PieEvent) {
        _events.tryEmit(e)
        val ls = listeners.load()
        val extra = extraListeners.load()
        val targets = buildList {
            ls[e.event]?.let { add(it) }
            ls["*"]?.let { add(it) }
            extra[e.event]?.forEach { add(it.callback) }
            extra["*"]?.forEach { add(it.callback) }
        }
        if (targets.isEmpty()) return
        client.callback {
            targets.forEach { cb ->
                try {
                    cb(e)
                } catch (t: Throwable) {
                    client.logger.error("listener error", t)
                }
            }
        }
    }

    internal fun fireLifecycle(name: String, e: PieEvent?) {
        val cb = lifecycle.load()[name] ?: return
        client.callback {
            try {
                cb(e)
            } catch (t: Throwable) {
                client.logger.error("lifecycle listener error", t)
            }
        }
    }

    internal fun detachAll() {
        hub = null
        v3?.close()
        v3 = null
    }
}

/** v3: one socket for one channel, with backoff reconnect. Serial context only. */
internal class V3Link(
    private val channel: Channel,
    private val client: PieSocket,
    private val url: String,
) {
    var shouldReconnect = false
    private var openedOnce = false
    private var closed = false
    private var socket: PieWebSocket? = null
    private val backoff = Backoff()
    private var retry: Job? = null
    val firstConnect = CompletableDeferred<Unit>()

    fun connect() {
        var mine: PieWebSocket? = null
        mine = client.transport.open(url, object : SocketListener {
            override fun onOpen() = client.post {
                if (socket !== mine) return@post
                openedOnce = true
                shouldReconnect = true
                backoff.reset()
                firstConnect.complete(Unit)
                channel.fireLifecycle("open", null)
            }

            override fun onText(text: String) = client.post {
                if (socket === mine) channel.dispatchText(text)
            }

            override fun onBinary(bytes: ByteArray) = client.post {
                if (socket === mine) channel.dispatchBinary(bytes)
            }

            override fun onEnd(opened: Boolean, code: Int?, reason: String?, error: Throwable?) = client.post {
                if (socket !== mine) return@post
                socket = null
                if (!openedOnce) {
                    firstConnect.completeExceptionally(
                        PieSocketException("Failed to make websocket connection", "ConnectError", error),
                    )
                }
                if (error != null) channel.fireLifecycle("error", null)
                channel.fireLifecycle("close", null)
                if (!closed && shouldReconnect && client.options.autoReconnect) {
                    val wait = backoff.next()
                    client.logger.log("v3 $url reconnecting in ${wait}ms")
                    retry = client.scope.launch(client.serial) {
                        delay(wait)
                        if (!closed && shouldReconnect) connect()
                    }
                }
            }
        })
        socket = mine
    }

    fun send(text: String) {
        socket?.send(text)
    }

    fun send(bytes: ByteArray) {
        socket?.send(bytes)
    }

    fun close() {
        closed = true
        shouldReconnect = false
        retry?.cancel()
        val s = socket
        socket = null
        s?.close()
    }
}

internal fun JsonObject.str(key: String): String? = (this[key] as? JsonPrimitive)?.contentOrNull

internal fun JsonElement?.asObject(): JsonObject? = this as? JsonObject

internal fun JsonElement.stringOrNull(): String? = runCatching { jsonPrimitive.contentOrNull }.getOrNull()
