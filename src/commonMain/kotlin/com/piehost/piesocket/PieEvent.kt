package com.piehost.piesocket

import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.contentOrNull

/**
 * One message received on a channel.
 *
 * @property event Event name, e.g. `chat-message` or `system::member_joined`.
 * @property data Message data (null for binary frames).
 * @property meta Message meta, if any.
 * @property bytes Payload of a `system::binary` event.
 * @property raw The frame as received, when it was text.
 */
class PieEvent(
    val event: String,
    val data: JsonElement?,
    val meta: JsonElement?,
    val bytes: ByteArray? = null,
    val raw: String? = null,
) {
    /** [data] as JSON text, handy from Swift. */
    val dataJson: String? get() = data?.toString()

    /** A string field of [data], or [data] itself when it is a string. */
    fun string(key: String? = null): String? {
        val d = data ?: return null
        val el = if (key == null) d else (d as? JsonObject)?.get(key) ?: return null
        return (el as? JsonPrimitive)?.contentOrNull
    }

    override fun toString(): String = "PieEvent($event, data=$data, meta=$meta, bytes=${bytes?.size})"
}

/**
 * A presence member.
 *
 * @property uuid Connection id of the member (one per tab or device).
 * @property user User id, from the token or `userId`.
 * @property raw The member as sent by the server.
 */
class Member(val uuid: String?, val user: String?, val raw: JsonElement) {
    override fun toString(): String = "Member(uuid=$uuid, user=$user)"
}

/** Returned by `addListener`; call [remove] to stop listening. */
class ListenerHandle internal constructor(private val onRemove: () -> Unit) {
    private var removed = false

    fun remove() {
        if (!removed) {
            removed = true
            onRemove()
        }
    }
}

/** Errors thrown by the SDK: connect failures, rejected subscribes, auth. */
class PieSocketException(message: String, val code: String = "PieSocketError", cause: Throwable? = null) :
    Exception(message, cause)
