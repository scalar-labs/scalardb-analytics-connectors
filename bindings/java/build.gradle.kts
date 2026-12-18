// The Java binding of the connector API. Its native side is two libraries:
// the JNI library libconnector_api_jni (crates/connector-api-jni), which
// calls the connector library libconnector_api (crates/connector-api)
// through its C API.

plugins {
    `java-library`
}

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(11)
    }
}

repositories {
    mavenCentral()
}

dependencies {
    testImplementation(platform("org.junit:junit-bom:5.11.4"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    // The tests consume read streams through Arrow Java's C Data interface,
    // as a caller would, and build offered plans with Substrait's protobuf
    // classes. The binding itself depends on neither: its API takes the
    // address of an ArrowArrayStream and plan bytes.
    testImplementation("org.apache.arrow:arrow-c-data:18.3.0")
    testRuntimeOnly("org.apache.arrow:arrow-memory-unsafe:18.3.0")
    testImplementation("io.substrait:protobuf:0.108.0")
    // Annotations that Arrow Java's classes carry but do not depend on, for
    // a compilation without warnings.
    testCompileOnly("org.checkerframework:checker-qual:3.49.2")
}

tasks.withType<JavaCompile>().configureEach {
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror"))
}

// The root build (settings.gradle.kts) is the repository root.
val repositoryRoot: File = rootDir

// The tests load the libraries built from this checkout, into its own target
// directory so that a shared CARGO_TARGET_DIR never supplies a stale build.
// It is a directory of the tests' own: a cdylib's file name does not depend on
// its features, so a build of libconnector_api with other features, such as
// the DuckDB adapter's, would overwrite this one in a shared directory while
// cargo still counted this build as fresh.
val cargoTargetDirectory = repositoryRoot.resolve("target/java-binding")
val connectorLibrary = cargoTargetDirectory.resolve("debug/" + System.mapLibraryName("connector_api"))
val jniLibrary = cargoTargetDirectory.resolve("debug/" + System.mapLibraryName("connector_api_jni"))
val misbehavingLibrary =
    cargoTargetDirectory.resolve("debug/examples/" + System.mapLibraryName("misbehaving_connector_api"))

// libconnector_api is built with the SDK's in-memory test Connector, which the
// tests open Data Sources of; it needs no Data Source of its own. Each library
// is built by a cargo invocation of its own: with both packages selected,
// cargo did not apply `--features connector-api/test-connector`.
val buildConnectorLibrary by tasks.registering(Exec::class) {
    description = "Builds libconnector_api with the test Connector for the tests."
    workingDir = repositoryRoot
    commandLine(
        "cargo", "build", "-p", "connector-api", "--features", "test-connector",
        "--target-dir", cargoTargetDirectory.path,
    )
}
// With libconnector_api_jni comes a connector library that returns malformed
// metadata results, for the tests of how the JNI library rejects them.
val buildJniLibrary by tasks.registering(Exec::class) {
    description = "Builds libconnector_api_jni and the misbehaving connector library for the tests."
    workingDir = repositoryRoot
    commandLine(
        "cargo", "build", "-p", "connector-api-jni", "--lib", "--example", "misbehaving_connector_api",
        "--target-dir", cargoTargetDirectory.path,
    )
}

// The platform directory under which a jar carries the libraries; it matches
// BundledLibrary.platform().
val nativePlatform: String = run {
    val osName = System.getProperty("os.name")
    val os = when {
        osName.startsWith("Linux") -> "linux"
        osName.startsWith("Mac OS X") -> "osx"
        else -> error("no connector library is built for $osName")
    }
    val arch = when (val osArch = System.getProperty("os.arch")) {
        "amd64", "x86_64" -> "x86_64"
        "aarch64", "arm64" -> "aarch64"
        else -> error("no connector library is built for $osArch")
    }
    "$os-$arch"
}

// The test classpath carries both libraries where a jar would, so that the
// binding extracts the JNI library in every test and the connector library
// in loadBundled(). Assembling every platform's libraries into the published
// jar is left to publishing.
val bundleNativeLibraries by tasks.registering(Sync::class) {
    dependsOn(buildConnectorLibrary, buildJniLibrary)
    from(connectorLibrary, jniLibrary)
    into(layout.buildDirectory.dir("bundled-libraries/com/scalar/db/analytics/connector/native/$nativePlatform"))
}
val bundledLibraries = layout.buildDirectory.dir("bundled-libraries")

sourceSets.test {
    runtimeClasspath += files(bundledLibraries).builtBy(bundleNativeLibraries)
}

tasks.test {
    useJUnitPlatform()
    // Loading and initializing the library are once per process, so each
    // test class gets a JVM of its own.
    forkEvery = 1
    // Arrow Java's memory module reads direct buffers' addresses.
    jvmArgs("--add-opens=java.base/java.nio=ALL-UNNAMED")
    systemProperty("connector.library", connectorLibrary.path)
    systemProperty("connector.jniLibrary", jniLibrary.path)
    systemProperty("connector.misbehavingLibrary", misbehavingLibrary.path)
    systemProperty("connector.bundledLibraries", bundledLibraries.get().asFile.path)
    // Extracted libraries stay in the build directory.
    systemProperty(
        "scalardb.analytics.connector.extractDirectory",
        layout.buildDirectory.dir("extracted-libraries").get().asFile.path,
    )
    systemProperty(
        "connector.header",
        repositoryRoot.resolve("crates/connector-api/include/scalardb_analytics_connector.h").path,
    )
    testLogging {
        events("passed", "skipped", "failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}
