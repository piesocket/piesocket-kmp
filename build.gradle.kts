plugins {
    alias(libs.plugins.kotlin.multiplatform)
    alias(libs.plugins.kotlin.serialization)
    alias(libs.plugins.android.kmp.library)
    alias(libs.plugins.maven.publish)
}

group = "com.piehost"
version = "8.0.0"

kotlin {
    jvmToolchain(providers.gradleProperty("jdk").getOrElse("17").toInt())

    androidLibrary {
        namespace = "com.piehost.piesocket"
        compileSdk = 37
        minSdk = 24
    }
    jvm()
    iosArm64()
    iosSimulatorArm64()
    iosX64()

    sourceSets {
        commonMain.dependencies {
            implementation(libs.ktor.client.core)
            implementation(libs.ktor.client.websockets)
            implementation(libs.coroutines.core)
            api(libs.serialization.json)
        }
        androidMain.dependencies {
            implementation(libs.ktor.client.okhttp)
        }
        jvmMain.dependencies {
            implementation(libs.ktor.client.okhttp)
        }
        iosMain.dependencies {
            implementation(libs.ktor.client.darwin)
        }
        commonTest.dependencies {
            implementation(kotlin("test"))
            implementation(libs.coroutines.test)
        }
    }
}

mavenPublishing {
    publishToMavenCentral()
    // Sign for Maven Central releases; local publishes skip it.
    if (providers.gradleProperty("signingInMemoryKey").isPresent) {
        signAllPublications()
    }
    pom {
        name.set("PieSocket Kotlin Multiplatform")
        description.set("PieSocket realtime client for Android, iOS and JVM.")
        url.set("https://github.com/piesocket/piesocket-kmp")
        licenses {
            license {
                name.set("MIT")
                url.set("https://opensource.org/licenses/MIT")
            }
        }
        developers {
            developer {
                id.set("piehost")
                name.set("PieHost")
            }
        }
        scm {
            url.set("https://github.com/piesocket/piesocket-kmp")
        }
    }
}
