package com.piehost.piesocket.internal

import io.ktor.client.HttpClient

/** Platform HTTP client with WebSockets (OkHttp on Android/JVM, Darwin on iOS). */
internal expect fun createHttpClient(): HttpClient
