# go2rtc Java MVP-1: Single-Process Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Land a single-process Java service that ingests one RTSP stream and serves it as an HLS playlist, configurable via YAML, fully tested. Validates the per-pod pipeline before cluster work begins.

**Architecture:** Tracer-bullet vertical slice. 8 Gradle modules (`core`, `parsers`, `containers`, `runtime`, `http`, `module-rtsp`, `module-hls`, `config`, `app`). Refcounted Netty `ByteBuf` packets. Virtual-thread per-stream worker. MPEG-TS muxing. Helidon Níma HTTP. TDD throughout.

**Tech Stack:** Java 21, Gradle 8.10 (Kotlin DSL), Netty 4.1, Helidon Níma 4.1, SnakeYAML 2.3, Jackson 2.18, JUnit 5.11, AssertJ 3.26, Testcontainers 1.20, ArchUnit 1.3, SLF4J 2.0 + Logback 1.5.

**Source of truth:** `/Users/metodihristov/go2rtc/go2rtc/docs/superpowers/specs/2026-05-15-go2rtc-java-rewrite-design.md`

**Out of scope (deferred to Plan 2):** `cluster/` module, K8s manifests, NGINX ingress, cluster-tier CI. This plan ends with a working `docker run` single-pod deployment.

---

## Phase 0 — Repository bootstrap

### Task P0.T1: Initialize new Git repository for Java port

**Files:**
- Create: `go2rtc-java/.gitkeep`

- [ ] **Step 1:** Create the repo directory next to the existing Go repo

```bash
mkdir -p /Users/metodihristov/go2rtc/go2rtc-java
cd /Users/metodihristov/go2rtc/go2rtc-java
git init
```

- [ ] **Step 2:** Verify git init succeeded

```bash
git status
```

Expected: `On branch main` (or `master`) `No commits yet`

- [ ] **Step 3:** Create placeholder so the directory is trackable

```bash
touch .gitkeep
```

- [ ] **Step 4:** First commit

```bash
git add .gitkeep
git commit -m "chore: initialize go2rtc-java repository"
```

- [ ] **Step 5:** Verify commit

```bash
git log --oneline
```

Expected: one commit with the chore message.

---

### Task P0.T2: Add Java/Gradle `.gitignore`

**Files:**
- Create: `go2rtc-java/.gitignore`

- [ ] **Step 1:** Write `.gitignore`

```
# Gradle
.gradle/
build/
!gradle/wrapper/gradle-wrapper.jar
!**/src/**/build/

# IntelliJ
.idea/
*.iml
*.iws
*.ipr
out/

# VS Code
.vscode/
*.code-workspace

# Eclipse
.classpath
.project
.settings/
bin/

# OS
.DS_Store
Thumbs.db

# Logs
*.log
hs_err_pid*

# Test artifacts
**/test-results/
**/jacoco/
**/coverage/
```

- [ ] **Step 2:** Commit

```bash
git add .gitignore
git commit -m "chore: add Java/Gradle .gitignore"
```

---

### Task P0.T3: Install Gradle wrapper at version 8.10

**Files:**
- Create: `gradle/wrapper/gradle-wrapper.properties`
- Create: `gradle/wrapper/gradle-wrapper.jar`
- Create: `gradlew`
- Create: `gradlew.bat`

- [ ] **Step 1:** Verify Gradle is installed locally

```bash
gradle --version
```

Expected: Gradle 8.x or newer. If not installed, run `brew install gradle` first.

- [ ] **Step 2:** Generate the wrapper

```bash
cd /Users/metodihristov/go2rtc/go2rtc-java
gradle wrapper --gradle-version 8.10 --distribution-type bin
```

Expected: Creates `gradlew`, `gradlew.bat`, and `gradle/wrapper/*`.

- [ ] **Step 3:** Verify wrapper works

```bash
./gradlew --version
```

Expected: `Gradle 8.10`.

- [ ] **Step 4:** Stage wrapper files

```bash
git add gradlew gradlew.bat gradle/
```

- [ ] **Step 5:** Commit

```bash
git commit -m "chore: add Gradle 8.10 wrapper"
```

---

### Task P0.T4: Create version catalog `gradle/libs.versions.toml`

**Files:**
- Create: `gradle/libs.versions.toml`

- [ ] **Step 1:** Write the catalog

```toml
[versions]
java = "21"
kotlin = "2.0.20"

netty = "4.1.115.Final"
helidon = "4.1.6"
snakeyaml = "2.3"
jackson = "2.18.1"
slf4j = "2.0.16"
logback = "1.5.12"
caffeine = "3.1.8"

junit = "5.11.3"
assertj = "3.26.3"
testcontainers = "1.20.4"
archunit = "1.3.0"
mockito = "5.14.2"

[libraries]
netty-all = { module = "io.netty:netty-all", version.ref = "netty" }
netty-codec-rtsp = { module = "io.netty:netty-codec-http", version.ref = "netty" }

helidon-webserver = { module = "io.helidon.webserver:helidon-webserver", version.ref = "helidon" }
helidon-http-media = { module = "io.helidon.http.media:helidon-http-media-jackson", version.ref = "helidon" }

snakeyaml = { module = "org.yaml:snakeyaml", version.ref = "snakeyaml" }
jackson-databind = { module = "com.fasterxml.jackson.core:jackson-databind", version.ref = "jackson" }
jackson-yaml = { module = "com.fasterxml.jackson.dataformat:jackson-dataformat-yaml", version.ref = "jackson" }
jackson-jsr310 = { module = "com.fasterxml.jackson.datatype:jackson-datatype-jsr310", version.ref = "jackson" }

slf4j-api = { module = "org.slf4j:slf4j-api", version.ref = "slf4j" }
logback-classic = { module = "ch.qos.logback:logback-classic", version.ref = "logback" }
caffeine = { module = "com.github.ben-manes.caffeine:caffeine", version.ref = "caffeine" }

junit-bom = { module = "org.junit:junit-bom", version.ref = "junit" }
junit-jupiter = { module = "org.junit.jupiter:junit-jupiter" }
assertj = { module = "org.assertj:assertj-core", version.ref = "assertj" }
mockito-core = { module = "org.mockito:mockito-core", version.ref = "mockito" }
mockito-junit = { module = "org.mockito:mockito-junit-jupiter", version.ref = "mockito" }

testcontainers-bom = { module = "org.testcontainers:testcontainers-bom", version.ref = "testcontainers" }
testcontainers-junit = { module = "org.testcontainers:junit-jupiter" }
testcontainers = { module = "org.testcontainers:testcontainers" }

archunit-junit5 = { module = "com.tngtech.archunit:archunit-junit5", version.ref = "archunit" }

[bundles]
test-base = ["junit-jupiter", "assertj"]
test-mockito = ["mockito-core", "mockito-junit"]
```

- [ ] **Step 2:** Commit

```bash
git add gradle/libs.versions.toml
git commit -m "chore: add Gradle version catalog"
```

---

### Task P0.T5: Create root `settings.gradle.kts` with all 8 subprojects

**Files:**
- Create: `settings.gradle.kts`

- [ ] **Step 1:** Write settings

```kotlin
rootProject.name = "go2rtc-java"

include(
    "core",
    "parsers",
    "containers",
    "runtime",
    "http",
    "module-rtsp",
    "module-hls",
    "config",
    "app",
)
```

- [ ] **Step 2:** Create each subproject directory with a stub `build.gradle.kts`

```bash
for m in core parsers containers runtime http module-rtsp module-hls config app; do
  mkdir -p "$m/src/main/java" "$m/src/test/java"
  cat > "$m/build.gradle.kts" <<'EOF'
plugins { id("go2rtc.java-conventions") }
EOF
done
```

- [ ] **Step 3:** Verify gradle recognizes the structure (will fail — conventions plugin missing yet, that's the next task)

```bash
./gradlew projects
```

Expected: lists all 9 projects (root + 8 subs) but fails to apply the conventions plugin. Confirm the project list appears, then move on.

- [ ] **Step 4:** Commit

```bash
git add settings.gradle.kts core parsers containers runtime http module-rtsp module-hls config app
git commit -m "chore: scaffold 8 Gradle subprojects"
```

---

### Task P0.T6: Create `buildSrc` with shared Java conventions plugin

**Files:**
- Create: `buildSrc/settings.gradle.kts`
- Create: `buildSrc/build.gradle.kts`
- Create: `buildSrc/src/main/kotlin/go2rtc.java-conventions.gradle.kts`

- [ ] **Step 1:** Write `buildSrc/settings.gradle.kts`

```kotlin
dependencyResolutionManagement {
    versionCatalogs {
        create("libs") {
            from(files("../gradle/libs.versions.toml"))
        }
    }
}
```

- [ ] **Step 2:** Write `buildSrc/build.gradle.kts`

```kotlin
plugins {
    `kotlin-dsl`
}

repositories {
    mavenCentral()
    gradlePluginPortal()
}
```

- [ ] **Step 3:** Write `buildSrc/src/main/kotlin/go2rtc.java-conventions.gradle.kts`

```kotlin
plugins {
    `java-library`
    jacoco
}

repositories {
    mavenCentral()
}

val libs = the<org.gradle.accessors.dm.LibrariesForLibs>()

java {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(21))
    }
    withSourcesJar()
}

tasks.withType<JavaCompile>().configureEach {
    options.release.set(21)
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror", "-parameters"))
}

dependencies {
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj)
    testImplementation(platform(libs.testcontainers.bom))
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test {
    useJUnitPlatform()
    testLogging {
        events("passed", "skipped", "failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
    jvmArgs(
        "-Dio.netty.leakDetectionLevel=PARANOID",
        "-XX:+EnableDynamicAgentLoading"
    )
    finalizedBy(tasks.jacocoTestReport)
}

tasks.jacocoTestReport {
    dependsOn(tasks.test)
    reports {
        xml.required.set(true)
        html.required.set(true)
    }
}
```

- [ ] **Step 4:** Verify the conventions plugin loads

```bash
./gradlew help
```

Expected: BUILD SUCCESSFUL.

- [ ] **Step 5:** Commit

```bash
git add buildSrc
git commit -m "chore: add Java 21 conventions plugin in buildSrc"
```

---

### Task P0.T7: Add root `build.gradle.kts` with project-wide defaults

**Files:**
- Create: `build.gradle.kts`

- [ ] **Step 1:** Write root build script

```kotlin
plugins {
    base
}

allprojects {
    group = "io.go2rtc"
    version = "0.1.0-SNAPSHOT"
}

tasks.register("printVersion") {
    doLast { println(version) }
}
```

- [ ] **Step 2:** Verify

```bash
./gradlew printVersion
```

Expected: `0.1.0-SNAPSHOT`

- [ ] **Step 3:** Commit

```bash
git add build.gradle.kts
git commit -m "chore: add root build script"
```

---

### Task P0.T8: Add `README.md`

**Files:**
- Create: `README.md`

- [ ] **Step 1:** Write README

```markdown
# go2rtc-java

Java 21 reimplementation of go2rtc, designed for Kubernetes deployment.

## Status

MVP-1 in progress. See `docs/superpowers/specs/` for the design spec and
`docs/superpowers/plans/` for the implementation plan.

## Quick start

```bash
./gradlew build
java -jar app/build/libs/go2rtc-app-0.1.0-SNAPSHOT.jar --config config.yaml
```

## Modules

| Module          | Purpose                                              |
|-----------------|------------------------------------------------------|
| `core`          | Producer/Consumer/Media/Codec/Receiver/Sender types  |
| `runtime`       | Stream orchestrator, codec negotiation, reconnect    |
| `parsers`       | RTP, H.264 NAL, SDP                                  |
| `containers`    | MPEG-TS muxer                                        |
| `module-rtsp`   | RTSP Producer (TCP interleaved)                      |
| `module-hls`    | HLS Consumer + HTTP routes                           |
| `http`          | Helidon Níma HTTP server                             |
| `config`        | YAML loader, env substitution, redaction             |
| `app`           | main(), wiring, fat-jar                              |
```

- [ ] **Step 2:** Commit

```bash
git add README.md
git commit -m "docs: add README"
```

---

### Task P0.T9: Add CI skeleton for fast tests

**Files:**
- Create: `.github/workflows/ci-fast.yml`

- [ ] **Step 1:** Write workflow

```yaml
name: ci-fast
on: [pull_request, push]
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-java@v4
        with:
          distribution: 'temurin'
          java-version: '21'
      - uses: gradle/actions/setup-gradle@v4
      - run: ./gradlew build --no-daemon
      - uses: actions/upload-artifact@v4
        if: failure()
        with:
          name: test-reports
          path: '**/build/reports/tests/**'
```

- [ ] **Step 2:** Commit

```bash
git add .github
git commit -m "ci: add fast-tier workflow"
```

---

### Task P0.T10: Verify full empty build passes

- [ ] **Step 1:** Clean build

```bash
./gradlew clean build
```

Expected: BUILD SUCCESSFUL. (No source files yet → no tests run, no compilation work.)

- [ ] **Step 2:** Verify no uncommitted files

```bash
git status
```

Expected: `nothing to commit, working tree clean`

- [ ] **Step 3:** No commit needed — this task is a checkpoint only.

---
