package com.piehost.piesocket

import kotlin.coroutines.CoroutineContext

/**
 * Client settings.
 *
 * @property apiKey Your PieSocket API key.
 * @property clusterId Cluster id; the host is `<clusterId>.piesocket.com` unless [clusterDomain] is set.
 * @property clusterDomain Host (and port) for self-hosted servers or custom domains, e.g. `localhost:4001`.
 * @property ssl Use `wss://` (true) or `ws://` (false).
 * @property version Protocol: 4 shares one socket across channels, 3 opens one per channel.
 * @property notifySelf Receive your own published messages.
 * @property presence Enable presence (member) events on every channel. Channels named `presence-*` always have it.
 * @property jwt Token for private channels; signed for one channel, so it only fits that channel.
 *   Pass a token per channel with `subscribe(channel, jwt)` instead.
 * @property authEndpoint Your backend URL that returns `{"auth": "<jwt>"}` for a POSTed `channel_name`.
 * @property authHeaders Headers sent to [authEndpoint].
 * @property forceAuth Treat every channel as private.
 * @property userId User id, used when the token has no `user` claim.
 * @property autoReconnect Reconnect after a drop, with backoff (1s base, 30s cap, jittered).
 * @property consoleLogs Print connection details.
 * @property callbackContext Where listener callbacks run, e.g. `Dispatchers.Main`. Default: a background thread.
 */
data class PieSocketOptions(
    val apiKey: String,
    val clusterId: String = "demo",
    val clusterDomain: String? = null,
    val ssl: Boolean = true,
    val version: Int = 4,
    val notifySelf: Boolean = false,
    val presence: Boolean = false,
    val jwt: String? = null,
    val authEndpoint: String? = null,
    val authHeaders: Map<String, String> = emptyMap(),
    val forceAuth: Boolean = false,
    val userId: String? = null,
    val autoReconnect: Boolean = true,
    val consoleLogs: Boolean = false,
    val callbackContext: CoroutineContext? = null,
)
