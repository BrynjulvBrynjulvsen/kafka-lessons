import java.util.zip.ZipFile

plugins {
    kotlin("jvm") version "2.3.21"
    kotlin("plugin.spring") version "2.3.21"
    id("org.springframework.boot") version "4.1.1"
    id("io.spring.dependency-management") version "1.1.7"
}

group = "io.bekk"
version = "0.1.0-SNAPSHOT"

repositories {
    exclusiveContent {
        forRepository { maven { url = uri("vendor/maven") } }
        filter { includeModule("no.brynjulvsen", "kafka-demo-backend") }
    }
    mavenCentral()
}

kotlin {
    jvmToolchain(21)
    compilerOptions { freeCompilerArgs.add("-Xjsr305=strict") }
}

dependencies {
    implementation("no.brynjulvsen:kafka-demo-backend:0.1.0-dev.0")
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.springframework.kafka:spring-kafka-test")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.withType<Test> { useJUnitPlatform() }

// Real, isolated Kafka for the existing browser suite; no external cluster needed.
tasks.register<JavaExec>("browserTestServer") {
    dependsOn(tasks.testClasses)
    classpath = sourceSets.test.get().runtimeClasspath
    mainClass.set("io.bekk.kafkalessons.BrowserTestServerKt")
}

tasks.processResources {
    from("src/main/kotlin/io/bekk/kafkalessons/ExperimentRuntime.kt") { into("static/lesson-source") }
}

val checkLessonPackage by tasks.registering {
    group = "verification"
    description = "Check the executable lesson JAR and its staged browser assets."
    val jar = tasks.bootJar.flatMap { it.archiveFile }
    inputs.file(jar)
    val assets = file("src/main/resources/static/toolkit")
    inputs.dir(assets)
    doLast {
        ZipFile(jar.get().asFile).use { zip ->
            val names = zip.entries().asSequence().map { it.name }.toSet()
            val static = "BOOT-INF/classes/static/"
            check(static + "index.html" in names && static + "migration.html" !in names)
            check(static + "js/kafka-client.js" in names)
            check(static + "lesson-source/ExperimentRuntime.kt" in names)
            check(names.none { it.startsWith("BOOT-INF/lib/presentation-") || it.startsWith(static + "kafka-demo/") })
            check(names.count { it.startsWith("BOOT-INF/lib/kafka-demo-backend-") ||
                it.startsWith("BOOT-INF/lib/backend-") } == 1)
            check(static + "toolkit/.demo-browser-assets.json" in names)
            assets.walkTopDown().filter { it.isFile }.forEach { asset ->
                val path = static + "toolkit/" + asset.relativeTo(assets).invariantSeparatorsPath
                val entry = checkNotNull(zip.getEntry(path)) { "Missing $path" }
                check(zip.getInputStream(entry).use { it.readBytes() }.contentEquals(asset.readBytes())) { path }
            }
        }
    }
}
tasks.check { dependsOn(checkLessonPackage) }
