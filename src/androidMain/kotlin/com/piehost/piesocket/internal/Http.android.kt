package com.piehost.piesocket.internal

import io.ktor.client.HttpClient
import io.ktor.client.engine.okhttp.OkHttp
import io.ktor.client.plugins.websocket.WebSockets

internal actual fun createHttpClient(): HttpClient = HttpClient(OkHttp) {
    install(WebSockets)
}
