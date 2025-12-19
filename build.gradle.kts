plugins {
    kotlin("jvm") version "1.9.22"
    application
}

group = "encodingservice"
version = "1.0-SNAPSHOT"

repositories {
    mavenCentral()
}

dependencies {
    testImplementation(kotlin("test"))
    implementation("com.github.albfernandez:juniversalchardet:2.4.0")
    implementation("org.apache.kafka:kafka-clients:3.6.1")
}

tasks.test {
    useJUnitPlatform()
}

kotlin {
    jvmToolchain(21)
}

application {
    mainClass.set("encodingservice.AppKt")
}

tasks.named<JavaExec>("run") {
    jvmArgs("-Dfile.encoding=UTF-8")
}