package com.piehost.piesocket

import com.piehost.piesocket.internal.Connection
import com.piehost.piesocket.internal.KtorTransport
import com.piehost.piesocket.internal.Logger
import com.piehost.piesocket.internal.Transport
import com.piehost.piesocket.internal.createHttpClient
import io.ktor.client.HttpClient
import io.ktor.client.request.forms.submitForm
import io.ktor.client.request.headers
import io.ktor.client.statement.bodyAsText
import io.ktor.http.encodeURLParameter
import io.ktor.http.parameters
import kotlin.concurrent.atomics.AtomicReference
import kotlin.concurrent.atomics.ExperimentalAtomicApi
import kotlin.uuid.ExperimentalUuidApi
import kotlin.uuid.Uuid
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull

/**
 * PieSocket realtime client.
 *
 * ```
 * val pie = PieSocket(PieSocketOptions(apiKey = "...", clusterId = "..."))
 * val chat = pie.subscribe("chat-room")
 * chat.listen("message") { e -> println(e.data) }
 * chat.publish("message", mapOf("text" to "hi"))
 * ```
 */
@OptIn(ExperimentalAtomicApi::class, ExperimentalCoroutinesApi::class)
class PieSocket internal constructor(
    val options: PieSocketOptions,
    transport: Transport?,
    dispatcher: CoroutineDispatcher?,
    private val http: HttpClient?,
) {
    constructor(options: PieSocketOptions) : this(options, null, null, null)

    // Every socket event, timer and state change runs here, one at a time.
    internal val serial: CoroutineDispatcher = dispatcher ?: Dispatchers.Default.limitedParallelism(1)
    internal val scope = CoroutineScope(SupervisorJob() + serial)
    internal val logger = Logger(options.consoleLogs)

    private val httpClient: HttpClient by lazy { http ?: createHttpClient() }
    internal val transport: Transport = transport ?: KtorTransport(httpClient, scope)

    private val connections = AtomicReference<Map<String, Channel>>(emptyMap())
    private var multiplex: Connection? = null
    private var multiplexOpening: Deferred<Channel>? = null

    /**
     * Subscribe to a channel.
     *
     * @param jwt Token for this channel only (private channels). Wins over the
     *   client `jwt` option and `authEndpoint`.
     * @throws PieSocketException when the connection or subscription fails.
     */
    suspend fun subscribe(channelId: String, jwt: String? = null): Channel = withContext(serial) {
        connections.load()[channelId]?.let { return@withContext it }
        if (options.version == 4) subscribeMultiplexed(channelId, jwt) else subscribeStandalone(channelId, jwt)
    }

    /** Leave a channel. Returns false if it was not subscribed. */
    fun unsubscribe(channelId: String): Boolean {
        val channel = connections.load()[channelId] ?: return false
        removeConnection(channelId)
        post { leave(channelId, channel) }
        return true
    }

    /** Subscribed channels by name. */
    fun getConnections(): Map<String, Channel> = connections.load()

    /** Leave every channel and release the client. */
    fun close() {
        val all = connections.load()
        connections.store(emptyMap())
        scope.launch {
            all.values.forEach { it.detachAll() }
            multiplex?.close()
            multiplex = null
            if (http == null && transport is KtorTransport) {
                runCatching { httpClient.close() }
            }
            scope.cancel()
        }
    }

    // ===== Internals (serial context) =====

    @OptIn(ExperimentalUuidApi::class)
    private fun newUuid(): String = Uuid.random().toString()

    private fun isPresence(channelId: String) = options.presence || channelId.startsWith("presence-")

    private suspend fun subscribeStandalone(channelId: String, jwtOverride: String?): Channel {
        val uuid = newUuid()
        val jwt = resolveAuth(channelId, jwtOverride)
        val channel = Channel(channelId, this)
        channel.uuid = uuid
        channel.jwt = jwt
        val link = V3Link(channel, this, endpoint(channelId, uuid, jwt, 3))
        channel.v3 = link
        link.connect()
        try {
            link.firstConnect.await()
        } catch (e: Throwable) {
            link.close()
            throw e
        }
        addConnection(channelId, channel)
        return channel
    }

    private suspend fun subscribeMultiplexed(channelId: String, jwtOverride: String?): Channel {
        val uuid = newUuid()
        val presence = isPresence(channelId)

        val conn = multiplex
        if (conn == null) {
            // Another first subscribe is opening the socket: wait, then join it.
            multiplexOpening?.let { opening ->
                runCatching { opening.await() }
                connections.load()[channelId]?.let { return it }
                return subscribeMultiplexed(channelId, jwtOverride)
            }
            val opening = scope.async(serial) { openPrimary(channelId, uuid, presence, jwtOverride) }
            multiplexOpening = opening
            try {
                return opening.await()
            } finally {
                if (multiplexOpening === opening) multiplexOpening = null
            }
        }

        val jwt = resolveAuth(channelId, jwtOverride)
        val channel = Channel(channelId, this)
        channel.uuid = uuid
        channel.jwt = jwt
        channel.hub = conn
        val params = subscribeParams(channelId, presence, uuid, jwt)
        channel.subscribeParams = params
        conn.attachChannel(channelId, channel)
        try {
            conn.subscribeChannel(channelId, params)
        } catch (e: Throwable) {
            conn.detachChannel(channelId)
            throw e
        }
        addConnection(channelId, channel)
        return channel
    }

    private suspend fun openPrimary(channelId: String, uuid: String, presence: Boolean, jwtOverride: String?): Channel {
        val jwt = resolveAuth(channelId, jwtOverride)
        val conn = Connection(this, endpoint(channelId, uuid, jwt, 4), channelId)
        val channel = Channel(channelId, this)
        channel.uuid = uuid
        channel.jwt = jwt
        channel.hub = conn
        conn.attachChannel(channelId, channel)
        multiplex = conn
        conn.connect()
        try {
            conn.firstConnect.await()
        } catch (e: Throwable) {
            if (multiplex === conn) multiplex = null
            conn.close()
            throw e
        }
        addConnection(channelId, channel)
        return channel
    }

    private suspend fun leave(channelId: String, channel: Channel) {
        val conn = multiplex
        val hub = channel.hub
        if (conn != null && hub === conn) {
            if (conn.isPrimary(channelId)) {
                val others = conn.channels.keys.filter { it != channelId }
                if (others.isEmpty()) {
                    conn.close()
                    multiplex = null
                } else {
                    // Promote another channel to primary, with its own token.
                    val nextId = others.first()
                    val next = conn.channels.getValue(nextId)
                    conn.detachChannel(channelId)
                    try {
                        conn.migratePrimary(nextId, endpoint(nextId, next.uuid, resolveAuth(nextId, next.jwt), 4))
                    } catch (e: Throwable) {
                        logger.error("primary migration failed", e)
                    }
                }
            } else {
                conn.detachChannel(channelId)
                conn.unsubscribeChannel(channelId)
            }
            channel.hub = null
            return
        }
        channel.detachAll()
    }

    private fun addConnection(id: String, ch: Channel) {
        while (true) {
            val cur = connections.load()
            if (connections.compareAndSet(cur, cur + (id to ch))) return
        }
    }

    private fun removeConnection(id: String) {
        while (true) {
            val cur = connections.load()
            if (connections.compareAndSet(cur, cur - id)) return
        }
    }

    private fun subscribeParams(channelId: String, presence: Boolean, uuid: String, jwt: String?): JsonObject =
        buildJsonObject {
            put("channel", JsonPrimitive(channelId))
            put("presence", JsonPrimitive(presence))
            put("uuid", JsonPrimitive(uuid))
            if (jwt != null) put("jwt", JsonPrimitive(jwt))
            options.userId?.let { put("user", JsonPrimitive(it)) }
        }

    internal fun endpoint(channelId: String, uuid: String, jwt: String?, version: Int): String {
        val domain = options.clusterDomain ?: "${options.clusterId}.piesocket.com"
        val protocol = if (options.ssl) "wss" else "ws"
        val q = StringBuilder()
        q.append("api_key=").append(options.apiKey.encodeURLParameter())
        q.append("&notify_self=").append(if (options.notifySelf) 1 else 0)
        q.append("&source=kmpsdk&v=").append(SDK_VERSION)
        q.append("&presence=").append(if (options.presence) 1 else 0)
        if (jwt != null) q.append("&jwt=").append(jwt.encodeURLParameter())
        options.userId?.let { q.append("&user=").append(it.encodeURLParameter()) }
        q.append("&uuid=").append(uuid)
        return "$protocol://$domain/v$version/${channelId.encodeURLParameter()}?$q"
    }

    private fun isGuarded(channelId: String) = options.forceAuth || channelId.startsWith("private-")

    /** Per-subscribe token, else client token, else authEndpoint for private channels. */
    internal suspend fun resolveAuth(channelId: String, jwtOverride: String?): String? {
        if (jwtOverride != null) return jwtOverride
        if (options.jwt != null) return options.jwt
        val url = options.authEndpoint
        if (!isGuarded(channelId) || url == null) return null
        val text = try {
            httpClient.submitForm(url, parameters { append("channel_name", channelId) }) {
                headers { options.authHeaders.forEach { (k, v) -> append(k, v) } }
            }.bodyAsText()
        } catch (e: Throwable) {
            throw PieSocketException("Could not fetch auth token", "AuthEndpointError", e)
        }
        val auth = runCatching { (Json.parseToJsonElement(text) as? JsonObject)?.get("auth") }
            .getOrElse { throw PieSocketException("Could not fetch auth token", "AuthEndpointResponseError", it) }
        return (auth as? JsonPrimitive)?.contentOrNull
    }

    /** Run on the serial context. */
    internal fun post(block: suspend () -> Unit) {
        scope.launch { block() }
    }

    /** Run a user callback where the app asked (default: right here). */
    internal fun callback(block: () -> Unit) {
        val ctx = options.callbackContext
        if (ctx == null) block() else scope.launch(ctx) { block() }
    }
}
