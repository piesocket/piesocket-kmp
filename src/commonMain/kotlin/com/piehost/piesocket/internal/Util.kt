package com.piehost.piesocket.internal

import kotlin.math.min
import kotlin.random.Random
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive

internal const val CONTROL_TIMEOUT_MS = 10_000L
internal const val RECONNECT_BASE_DELAY_MS = 1_000L
internal const val RECONNECT_MAX_DELAY_MS = 30_000L

// Binary smuggled in a JSON frame on a secondary channel (wire name only;
// apps always see `system::binary`). Not `system:` prefixed: the server
// would treat that as a control frame.
internal const val PIE_BINARY_EVENT = "pie::binary"

/** Exponential backoff with full jitter. */
internal class Backoff {
    var attempt = 0
        private set

    fun next(): Long {
        val capped = min(RECONNECT_MAX_DELAY_MS, RECONNECT_BASE_DELAY_MS shl min(attempt, 20))
        attempt++
        return Random.nextLong(capped + 1)
    }

    fun reset() {
        attempt = 0
    }
}

internal class Logger(private val enabled: Boolean) {
    fun log(msg: String) {
        if (enabled) println("PieSocket: $msg")
    }

    fun error(msg: String, e: Throwable? = null) {
        if (enabled) println("PieSocket error: $msg${e?.let { " ($it)" } ?: ""}")
    }
}

/** Plain Kotlin values (maps, lists, strings, numbers...) to JSON. */
internal fun toJsonElement(value: Any?): JsonElement = when (value) {
    null -> JsonNull
    is JsonElement -> value
    is String -> JsonPrimitive(value)
    is Number -> JsonPrimitive(value)
    is Boolean -> JsonPrimitive(value)
    is Map<*, *> -> JsonObject(value.entries.associate { (k, v) -> k.toString() to toJsonElement(v) })
    is Iterable<*> -> JsonArray(value.map { toJsonElement(it) })
    is Array<*> -> JsonArray(value.map { toJsonElement(it) })
    else -> JsonPrimitive(value.toString())
}
