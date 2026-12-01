package com.piehost.piesocket.internal

/** Events from one WebSocket. [onEnd] is called exactly once. */
internal interface SocketListener {
    fun onOpen()
    fun onText(text: String)
    fun onBinary(bytes: ByteArray)

    /**
     * The socket is finished.
     * @param opened whether it ever opened (false = the connect failed)
     * @param error the failure, if any
     */
    fun onEnd(opened: Boolean, code: Int?, reason: String?, error: Throwable?)
}

internal interface PieWebSocket {
    /** Queued until open; dropped if the socket fails. */
    fun send(text: String)
    fun send(bytes: ByteArray)
    fun close()
}

/** Opens sockets. Ktor in production, a fake in tests. */
internal fun interface Transport {
    fun open(url: String, listener: SocketListener): PieWebSocket
}
