# Publishing piesocket-kmp

Publishes to Maven Central with the Vanniktech plugin.

1. One-time: a Maven Central (Sonatype Central Portal) account with the
   `com.piehost` namespace verified, and a GPG key.
2. Credentials in `~/.gradle/gradle.properties` (never in the repo):
   ```properties
   mavenCentralUsername=...
   mavenCentralPassword=...
   signingInMemoryKey=...          # ASCII-armored private key
   signingInMemoryKeyPassword=...
   ```
3. Run the tests and the demo (`demos/kmp-demo`, see its README).
4. Bump `VERSION_NAME` in `gradle.properties` and `SDK_VERSION` in
   `src/commonMain/.../Version.kt`, add the CHANGELOG entry.
5. Publish (needs macOS for the iOS targets):
   ```bash
   ./gradlew publishAndReleaseToMavenCentral
   ```
6. `git tag vX.Y.Z && git push --tags`

Local check without credentials: `./gradlew publishToMavenLocal`.
