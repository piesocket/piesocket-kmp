package com.piehost.piesocket

import com.piehost.piesocket.internal.PieWebSocket
import com.piehost.piesocket.internal.SocketListener
import com.piehost.piesocket.internal.Transport
import kotlin.io.encoding.Base64
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertSame
import kotlin.test.assertTrue
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive

private class FakeSocket(val url: String, val listener: SocketListener) : PieWebSocket {
    val sent = mutableListOf<String>()
    val sentBytes = mutableListOf<ByteArray>()
    var closed = false
    override fun send(text: String) {
        sent += text
    }

    override fun send(bytes: ByteArray) {
        sentBytes += bytes
    }

    override fun close() {
        closed = true
    }

    fun frames(): List<JsonObject> = sent.map { Json.parseToJsonElement(it).jsonObject }
    fun open() = listener.onOpen()
    fun text(json: String) = listener.onText(json)
    fun end(opened: Boolean = true, error: Throwable? = null) = listener.onEnd(opened, null, null, error)
}

private class FakeTransport : Transport {
    val sockets = mutableListOf<FakeSocket>()
    val last get() = sockets.last()
    override fun open(url: String, listener: SocketListener): PieWebSocket = FakeSocket(url, listener).also { sockets += it }
}

@OptIn(ExperimentalCoroutinesApi::class)
class PieSocketTest {
    private fun TestScope.client(
        transport: FakeTransport,
        options: PieSocketOptions = PieSocketOptions(apiKey = "k", clusterId = "nyc1"),
    ) = PieSocket(options, transport, StandardTestDispatcher(testScheduler), null)

    private fun subscribed(room: String) = """{"event":"system::subscribe_success","data":{"channel":"$room"}}"""

    @Test
    fun firstSubscribeOpensOneV4SocketAndResolvesOnOpen() = runTest {
        val t = FakeTransport()
        val pie = client(t)
        val pending = async { pie.subscribe("room-1") }
        runCurrent()
        assertEquals(1, t.sockets.size)
        val url = t.last.url
        assertTrue(url.startsWith("wss://nyc1.piesocket.com/v4/room-1?"), url)
        assertTrue("api_key=k" in url && "source=kmpsdk" in url && "uuid=" in url, url)
        t.last.open()
        val ch = pending.await()
        assertEquals("room-1", ch.channelId)
        assertSame(ch, pie.getConnections()["room-1"])
    }

    @Test
    fun concurrentFirstSubscribesShareOneSocket() = runTest {
        val t = FakeTransport()
        val pie = client(t)
        val a = async { pie.subscribe("a") }
        val b = async { pie.subscribe("b") }
        runCurrent()
        assertEquals(1, t.sockets.size)
        t.last.open()
        runCurrent()
        t.last.text(subscribed("b"))
        assertEquals("a", a.await().channelId)
        assertEquals("b", b.await().channelId)
        assertEquals(1, t.sockets.size)
    }

    @Test
    fun secondarySubscribeSendsItsOwnTokenAndTagsFrames() = runTest {
        val t = FakeTransport()
        val pie = client(t)
        val a = async { pie.subscribe("private-a", jwt = "tok-a") }
        runCurrent()
        assertTrue("jwt=tok-a" in t.last.url)
        t.last.open()
        a.await()
        val b = async { pie.subscribe("private-b", jwt = "tok-b") }
        runCurrent()
        val sub = t.last.frames().first { it["event"]!!.jsonPrimitive.content == "system::subscribe" }
        assertEquals("tok-b", sub["data"]!!.jsonObject["jwt"]!!.jsonPrimitive.content)
        t.last.text(subscribed("private-b"))
        val chB = b.await()
        chB.publish("hello", mapOf("x" to 1))
        runCurrent()
        val pub = t.last.frames().last()
        assertEquals("private-b", pub["system::channel"]!!.jsonPrimitive.content)
        assertEquals("hello", pub["event"]!!.jsonPrimitive.content)
    }

    @Test
    fun perSubscribeTokenWinsOverClientToken() = runTest {
        val t = FakeTransport()
        val pie = client(t, PieSocketOptions(apiKey = "k", jwt = "client-tok"))
        val a = async { pie.subscribe("private-a", jwt = "mine") }
        runCurrent()
        assertTrue("jwt=mine" in t.last.url && "client-tok" !in t.last.url)
        t.last.open()
        a.await()
    }

    @Test
    fun subscribeErrorRejects() = runTest {
        val t = FakeTransport()
        val pie = client(t)
        val a = async { pie.subscribe("a") }
        runCurrent()
        t.last.open()
        a.await()
        val b = async { runCatching { pie.subscribe("private-b") } }
        runCurrent()
        t.last.text("""{"event":"system::subscribe_error","data":{"channel":"private-b","error":"Authentication failed"}}""")
        val r = b.await()
        assertTrue(r.isFailure)
        assertNull(pie.getConnections()["private-b"])
    }

    @Test
    fun inboundFramesRouteBySystemChannel() = runTest {
        val t = FakeTransport()
        val pie = client(t)
        val a = async { pie.subscribe("a") }
        runCurrent()
        t.last.open()
        val chA = a.await()
        val b = async { pie.subscribe("b") }
        runCurrent()
        t.last.text(subscribed("b"))
        val chB = b.await()
        val gotA = mutableListOf<String>()
        val gotB = mutableListOf<String>()
        chA.listen("*") { gotA += it.event }
        chB.listen("*") { gotB += it.event }
        t.last.text("""{"event":"to-b","data":{},"system::channel":"b"}""")
        t.last.text("""{"event":"to-a","data":{}}""")
        runCurrent()
        assertEquals(listOf("to-a"), gotA)
        assertEquals(listOf("to-b"), gotB)
    }

    @Test
    fun presenceDeltasKeepTheRoster() = runTest {
        val t = FakeTransport()
        val pie = client(t)
        val a = async { pie.subscribe("room") }
        runCurrent()
        t.last.open()
        val ch = a.await()
        t.last.text("""{"event":"system::member_list","data":{"members":[{"uuid":"1","user":"alice"}]}}""")
        t.last.text("""{"event":"system::member_joined","data":{"member":{"uuid":"2","user":"bob"}}}""")
        t.last.text("""{"event":"system::member_joined","data":{"member":{"uuid":"2","user":"bob"}}}""")
        runCurrent()
        assertEquals(listOf("alice", "bob"), ch.members.map { it.user })
        assertEquals("bob", ch.getMemberByUUID("2")?.user)
        t.last.text("""{"event":"system::member_left","data":{"member":{"uuid":"1","user":"alice"}}}""")
        runCurrent()
        assertEquals(listOf("bob"), ch.members.map { it.user })
    }

    @Test
    fun listenReplacesAddListenerStacksAndRemoves() = runTest {
        val t = FakeTransport()
        val pie = client(t)
        val a = async { pie.subscribe("room") }
        runCurrent()
        t.last.open()
        val ch = a.await()
        val first = mutableListOf<Int>()
        val second = mutableListOf<Int>()
        val extra = mutableListOf<Int>()
        ch.listen("e") { first += 1 }
        ch.listen("e") { second += 1 }
        val h = ch.addListener("e") { extra += 1 }
        ch.addListener("e") { error("listener bug") }
        t.last.text("""{"event":"e","data":{}}""")
        runCurrent()
        h.remove()
        t.last.text("""{"event":"e","data":{}}""")
        runCurrent()
        assertEquals(0, first.size)
        assertEquals(2, second.size)
        assertEquals(1, extra.size)
    }

    @Test
    fun binaryOnPrimaryIsRawAndOnSecondaryIsWrapped() = runTest {
        val t = FakeTransport()
        val pie = client(t)
        val a = async { pie.subscribe("a") }
        runCurrent()
        t.last.open()
        val chA = a.await()
        val b = async { pie.subscribe("b") }
        runCurrent()
        t.last.text(subscribed("b"))
        val chB = b.await()
        val bytes = ByteArray(300) { it.toByte() }
        chA.send(bytes)
        chB.send(bytes)
        runCurrent()
        assertContentEquals(bytes, t.last.sentBytes.single())
        val wrapped = t.last.frames().last()
        assertEquals("pie::binary", wrapped["event"]!!.jsonPrimitive.content)
        assertContentEquals(bytes, Base64.decode(wrapped["data"]!!.jsonPrimitive.content))

        var got: ByteArray? = null
        chB.listen("system::binary") { got = it.bytes }
        t.last.text("""{"event":"pie::binary","system::channel":"b","data":"${Base64.encode(bytes)}"}""")
        runCurrent()
        assertContentEquals(bytes, got)
    }

    @Test
    fun reconnectsWithBackoffAndReplaysSubscriptions() = runTest {
        val t = FakeTransport()
        val pie = client(t)
        val a = async { pie.subscribe("a") }
        runCurrent()
        t.last.open()
        a.await()
        val b = async { pie.subscribe("b") }
        runCurrent()
        t.last.text(subscribed("b"))
        b.await()
        t.last.end()
        runCurrent()
        assertEquals(1, t.sockets.size, "waits before reconnecting")
        advanceTimeBy(1_001)
        runCurrent()
        assertEquals(2, t.sockets.size)
        t.last.open()
        runCurrent()
        val replay = t.last.frames().filter { it["event"]!!.jsonPrimitive.content == "system::subscribe" }
        assertEquals("b", replay.single()["data"]!!.jsonObject["channel"]!!.jsonPrimitive.content)
    }

    @Test
    fun failedRetriesKeepRetryingWithGrowingDelays() = runTest {
        val t = FakeTransport()
        val pie = client(t)
        val a = async { pie.subscribe("a") }
        runCurrent()
        t.last.open()
        a.await()
        t.last.end()
        repeat(4) {
            advanceTimeBy(31_000)
            runCurrent()
            t.last.end(opened = false, error = RuntimeException("refused"))
        }
        advanceTimeBy(31_000)
        runCurrent()
        assertEquals(6, t.sockets.size)
    }

    @Test
    fun fatalServerErrorStopsReconnecting() = runTest {
        val t = FakeTransport()
        val pie = client(t)
        val a = async { pie.subscribe("private-a", jwt = "bad") }
        runCurrent()
        t.last.open()
        a.await()
        t.last.text("""{"event":"system::error","data":"Authentication failed","error":"Authentication failed"}""")
        t.last.end()
        advanceTimeBy(120_000)
        runCurrent()
        assertEquals(1, t.sockets.size)
    }

    @Test
    fun nonFatalErrorStillReconnects() = runTest {
        val t = FakeTransport()
        val pie = client(t)
        val a = async { pie.subscribe("a") }
        runCurrent()
        t.last.open()
        a.await()
        t.last.text("""{"event":"system::error","data":"Kicked"}""")
        t.last.end()
        advanceTimeBy(31_000)
        runCurrent()
        assertEquals(2, t.sockets.size)
    }

    @Test
    fun failedFirstConnectRejectsSubscribeAndLaterSubscribeWorks() = runTest {
        val t = FakeTransport()
        val pie = client(t)
        val a = async { runCatching { pie.subscribe("a") } }
        runCurrent()
        t.last.end(opened = false, error = RuntimeException("offline"))
        val r = a.await()
        assertTrue(r.isFailure)
        assertTrue(r.exceptionOrNull() is PieSocketException)
        advanceTimeBy(60_000)
        assertEquals(1, t.sockets.size, "no retry for a subscribe that failed")
        val b = async { pie.subscribe("a") }
        runCurrent()
        t.last.open()
        assertEquals("a", b.await().channelId)
    }

    @Test
    fun autoReconnectFalseStaysDown() = runTest {
        val t = FakeTransport()
        val pie = client(t, PieSocketOptions(apiKey = "k", autoReconnect = false))
        val a = async { pie.subscribe("a") }
        runCurrent()
        t.last.open()
        a.await()
        t.last.end()
        advanceTimeBy(120_000)
        assertEquals(1, t.sockets.size)
    }

    @Test
    fun unsubscribingPrimaryMigratesWithTheNextChannelsToken() = runTest {
        val t = FakeTransport()
        val pie = client(t)
        val a = async { pie.subscribe("private-a", jwt = "tok-a") }
        runCurrent()
        t.last.open()
        a.await()
        val b = async { pie.subscribe("private-b", jwt = "tok-b") }
        runCurrent()
        t.last.text(subscribed("private-b"))
        b.await()
        val old = t.last
        assertTrue(pie.unsubscribe("private-a"))
        runCurrent()
        assertTrue(old.closed)
        assertTrue(t.last.url.contains("/v4/private-b?") && "jwt=tok-b" in t.last.url, t.last.url)
        assertNull(pie.getConnections()["private-a"])
        assertNotNull(pie.getConnections()["private-b"])
    }

    @Test
    fun unsubscribingLastChannelClosesTheSocket() = runTest {
        val t = FakeTransport()
        val pie = client(t)
        val a = async { pie.subscribe("a") }
        runCurrent()
        t.last.open()
        a.await()
        assertTrue(pie.unsubscribe("a"))
        runCurrent()
        assertTrue(t.last.closed)
        advanceTimeBy(60_000)
        assertEquals(1, t.sockets.size)
        assertEquals(false, pie.unsubscribe("a"))
    }

    @Test
    fun v3OpensOneSocketPerChannelAndBacksOff() = runTest {
        val t = FakeTransport()
        val pie = client(t, PieSocketOptions(apiKey = "k", version = 3))
        val a = async { pie.subscribe("a") }
        runCurrent()
        assertTrue("/v3/a?" in t.last.url)
        t.last.open()
        val ch = a.await()
        val b = async { pie.subscribe("b") }
        runCurrent()
        t.last.open()
        b.await()
        assertEquals(2, t.sockets.size)
        t.sockets[0].end()
        runCurrent()
        assertEquals(2, t.sockets.size)
        advanceTimeBy(1_001)
        runCurrent()
        assertEquals(3, t.sockets.size)
        t.last.open()
        val got = mutableListOf<String>()
        ch.listen("x") { got += it.event }
        t.last.text("""{"event":"x","data":{}}""")
        runCurrent()
        assertEquals(listOf("x"), got)
        advanceUntilIdle()
    }

    @Test
    fun v3FatalErrorStopsReconnecting() = runTest {
        val t = FakeTransport()
        val pie = client(t, PieSocketOptions(apiKey = "k", version = 3))
        val a = async { pie.subscribe("a") }
        runCurrent()
        t.last.open()
        a.await()
        t.last.text("""{"error":"Unknown API Key"}""")
        t.last.end()
        advanceTimeBy(120_000)
        assertEquals(1, t.sockets.size)
    }

    @Test
    fun v3PresenceUsesFullLists() = runTest {
        val t = FakeTransport()
        val pie = client(t, PieSocketOptions(apiKey = "k", version = 3))
        val a = async { pie.subscribe("a") }
        runCurrent()
        t.last.open()
        val ch = a.await()
        t.last.text("""{"event":"system:member_joined","data":{"members":[{"uuid":"1","user":"a"},{"uuid":"2","user":"b"}]}}""")
        runCurrent()
        assertEquals(2, ch.members.size)
    }

    @Test
    fun publishBuildsEventDataMeta() = runTest {
        val t = FakeTransport()
        val pie = client(t)
        val a = async { pie.subscribe("a") }
        runCurrent()
        t.last.open()
        val ch = a.await()
        ch.publish("chat", mapOf("text" to "hi", "n" to 2, "list" to listOf(true, null)), mapOf("from" to "me"))
        runCurrent()
        val f = t.last.frames().last()
        assertEquals("""{"event":"chat","data":{"text":"hi","n":2,"list":[true,null]},"meta":{"from":"me"}}""", f.toString())
    }

    @Test
    fun subscribingTheSameChannelTwiceReturnsTheSameHandle() = runTest {
        val t = FakeTransport()
        val pie = client(t)
        val a = async { pie.subscribe("a") }
        runCurrent()
        t.last.open()
        val first = a.await()
        assertSame(first, pie.subscribe("a"))
    }

    @Test
    fun controlFrameTimesOut() = runTest {
        val t = FakeTransport()
        val pie = client(t)
        val a = async { pie.subscribe("a") }
        runCurrent()
        t.last.open()
        a.await()
        assertFailsWith<PieSocketException> { pie.subscribe("b") }
    }
}
