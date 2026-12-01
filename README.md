# PieSocket Kotlin Multiplatform

Realtime client for [PieSocket](https://www.piesocket.com) on **Android, iOS and JVM**
(desktop and server). Pub/sub channels, presence, private channels, binary messages,
and automatic reconnect. For video and audio, see `piertc-kmp`.

## Install

```kotlin
// build.gradle.kts
kotlin {
    sourceSets {
        commonMain.dependencies {
            implementation("com.piehost:piesocket-kmp:8.0.0")
        }
    }
}
```

Android apps need `compileSdk = 37` or newer (required by the OkHttp version Ktor uses). `minSdk` is 24.

## Quick start

```kotlin
val pie = PieSocket(PieSocketOptions(apiKey = "your-api-key", clusterId = "your-cluster-id"))

val chat = pie.subscribe("chat-room")                 // suspend
chat.listen("message") { e -> println(e.string("text")) }
chat.publish("message", mapOf("text" to "hello"))

pie.unsubscribe("chat-room")
pie.close()
```

Version 4 (the default) shares one WebSocket across every channel you subscribe to.
Set `version = 3` for one socket per channel.

## Receiving

```kotlin
channel.listen("event") { e -> }          // one callback per event (replaces)
val h = channel.addListener("event") { }  // any number; h.remove() to stop
channel.listen("*") { e -> e.event }      // every event
channel.events.collect { e -> }           // as a Flow
channel.on("close") { }                   // lifecycle: open, close, error, message
```

`PieEvent` has `event`, `data` (`JsonElement`), `meta`, `bytes` (binary) and
`string("key")`. Callbacks run on a background thread; pass
`callbackContext = Dispatchers.Main` to get them on the main thread.

## Sending

```kotlin
channel.publish("event", mapOf("a" to 1), meta = mapOf("from" to "me"))  // maps, lists, JsonElement...
channel.send(byteArray)                                                  // binary: others get system::binary
channel.send(buildJsonObject { put("event", "dm"); put("system::to", "bob") })  // direct message
```

## Presence

```kotlin
val pie = PieSocket(PieSocketOptions(apiKey = key, presence = true, userId = "alice"))
val room = pie.subscribe("room")
room.members           // List<Member> (uuid, user)
room.membersFlow       // StateFlow
room.refreshMembers()  // re-sync from the server
```

Channels named `presence-*` always have presence. Each connection (tab, device) is its own member.

## Private channels

`private-` channels need a JWT signed for that channel. First match wins:

```kotlin
pie.subscribe("private-orders", jwt = ordersToken)              // 1. per channel
PieSocketOptions(apiKey = key, jwt = token)                       // 2. one token (fits one channel)
PieSocketOptions(apiKey = key, authEndpoint = "https://you/auth") // 3. POST channel_name -> {"auth": "<jwt>"}
```

## Reconnect

After a drop the client reconnects with exponential backoff (1s base, 30s cap,
jittered) and re-subscribes every channel. It stops on fatal server errors (bad
token, unknown key). `autoReconnect = false` turns it off. A first connect that
fails makes `subscribe` throw `PieSocketException`.

## Options

| Option | Default |
|---|---|
| `apiKey` | required |
| `clusterId` | `demo` |
| `clusterDomain` | `<clusterId>.piesocket.com` (set for self-hosted, e.g. `localhost:4001`) |
| `ssl` | `true` |
| `version` | `4` |
| `notifySelf` | `false` |
| `presence` | `false` |
| `jwt`, `authEndpoint`, `authHeaders`, `forceAuth` | private channels |
| `userId` | `null` |
| `autoReconnect` | `true` |
| `consoleLogs` | `false` |
| `callbackContext` | background thread |

## Swift

From Swift, `subscribe` is `async` and callbacks are closures. Swift-only apps
should use [piesocket-swift](https://github.com/piesocket/piesocket-swift).

## Versioning

piesocket-kmp follows the other PieSocket SDKs' major version (8.x).

## Development

```bash
./gradlew jvmTest iosSimulatorArm64Test   # unit tests
./gradlew publishToMavenLocal
```

Integration tests against a real server live in `demos/kmp-demo`.
