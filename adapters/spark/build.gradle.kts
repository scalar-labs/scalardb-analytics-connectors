// The Spark adapter: one jar per Spark release line, each compiled and tested
// against that line, from the same sources. It calls the connector library
// through the Java binding (bindings/java), a project of the same root build
// (settings.gradle.kts at the repository root).

plugins {
    // No main or test source set: each Spark line has its own (below).
    `java-base`
    // Relocates the adapter's protobuf and Substrait classes in its jars.
    id("com.gradleup.shadow") version "8.3.9"
}

java {
    toolchain {
        // The oldest Java that Spark 4 runs on.
        languageVersion = JavaLanguageVersion.of(17)
    }
}

repositories {
    mavenCentral()
}

// The Spark release lines, each with the release it is compiled and tested
// against and that release's Arrow Java version, whose arrow-c-data the
// line's jar carries. Adding a line is one entry here; CI builds every line.
class SparkLine(val version: String, val arrow: String)

val sparkLines = linkedMapOf(
    "4.0" to SparkLine("4.0.5", "18.1.0"),
    "4.1" to SparkLine("4.1.4", "18.3.0"),
)

// The protobuf runtime of the generated Substrait classes, with protoc of the
// same release. The jars relocate both: Spark brings its own, older protobuf.
val protobufVersion = "4.34.1"

// Spark 4 is published for Scala 2.13 only.
val scalaBinaryVersion = "2.13"

// The binding's project path (settings.gradle.kts).
val binding = ":scalardb-analytics-connector"
// The root build (settings.gradle.kts) is the repository root.
val repositoryRoot: File = rootDir

// What the binding's build makes for its own tests (bindings/java/build.gradle.kts):
// the test library libconnector_api, built by `cargo build-test-library`
// (.cargo/config.toml) into target/test-library, and libconnector_api_jni,
// copied into a directory laid out as a jar carries them. The adapter's tests
// put that directory on their classpath too, so that the binding extracts
// both libraries from it.
val bundleNativeLibraries = "$binding:bundleNativeLibraries"
val bundledLibraries = project(binding).layout.buildDirectory.dir("bundled-libraries")
val connectorLibrary =
    repositoryRoot.resolve("target/test-library/debug/" + System.mapLibraryName("connector_api"))

// The JVM options with which Spark's launcher starts a driver or an executor on
// Java 17 (org.apache.spark.launcher.JavaModuleOptions; 4.1's, a superset of
// 4.0's). The tests start Spark inside the test JVM, so they set them there.
val sparkJvmOptions = listOf(
    "-XX:+IgnoreUnrecognizedVMOptions",
    "--add-modules=jdk.incubator.vector",
    "--add-opens=java.base/java.lang=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
    "--add-opens=java.base/java.io=ALL-UNNAMED",
    "--add-opens=java.base/java.net=ALL-UNNAMED",
    "--add-opens=java.base/java.nio=ALL-UNNAMED",
    "--add-opens=java.base/java.util=ALL-UNNAMED",
    "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
    "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
    "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
    "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
    "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
    "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED",
    "-Djdk.reflect.useDirectMethodHandle=false",
    "-Dio.netty.tryReflectionSetAccessible=true",
    "-Dio.netty.allocator.type=pooled",
    "-Dio.netty.handler.ssl.defaultEndpointVerificationAlgorithm=NONE",
    "--enable-native-access=ALL-UNNAMED",
)

// Substrait's Java classes, generated from the protobuf definitions of the
// specification version that the library's Rust `substrait` crate pins
// (v0.69.0): the published Java artifacts no longer have that version's
// extension URIs. The development shell names the definitions, as for the
// DuckDB adapter (nix/substrait-proto.nix); protoc comes from Maven Central.
val substraitProtoDirectory: String? = System.getenv("SUBSTRAIT_PROTO_DIR")
val protoc: Configuration by configurations.creating
val protobufJava: Configuration by configurations.creating
dependencies {
    val osName = System.getProperty("os.name")
    val os = when {
        osName.startsWith("Linux") -> "linux"
        osName.startsWith("Mac OS X") -> "osx"
        else -> "unsupported"
    }
    val arch = when (System.getProperty("os.arch")) {
        "amd64", "x86_64" -> "x86_64"
        "aarch64", "arm64" -> "aarch_64"
        else -> "unsupported"
    }
    protoc("com.google.protobuf:protoc:$protobufVersion:$os-$arch@exe")
    protobufJava("com.google.protobuf:protobuf-java:$protobufVersion")
}
val generatedSubstrait = layout.buildDirectory.dir("generated/substrait")
val generateSubstrait by tasks.registering(Exec::class) {
    description = "Generates the Substrait Java classes of the pinned specification."
    // The offered plans need these and what they import.
    val protos = listOf(
        "substrait/plan.proto",
        "substrait/algebra.proto",
        "substrait/type.proto",
        "substrait/extensions/extensions.proto",
    )
    val wellKnownTypes = layout.buildDirectory.dir("protobuf-includes")
    inputs.files(protoc)
    inputs.property("protos", protos)
    if (substraitProtoDirectory != null) {
        inputs.dir(substraitProtoDirectory)
    }
    outputs.dir(generatedSubstrait)
    doFirst {
        checkNotNull(substraitProtoDirectory) {
            "SUBSTRAIT_PROTO_DIR must name the proto directory of Substrait v0.69.0, as the development shell does"
        }
        val out = generatedSubstrait.get().asFile
        out.deleteRecursively()
        out.mkdirs()
        // protobuf-java carries the well-known types, such as google/protobuf/any.proto.
        copy {
            from(zipTree(protobufJava.singleFile)) { include("google/protobuf/*.proto") }
            into(wellKnownTypes)
        }
        val executable = protoc.singleFile
        executable.setExecutable(true)
        commandLine(
            listOf(
                executable.path,
                "--proto_path=$substraitProtoDirectory",
                "--proto_path=${wellKnownTypes.get().asFile.path}",
                "--java_out=${out.path}",
            ) + protos,
        )
    }
}
// Generated code is compiled on its own, without the adapter's lint options.
val substrait = sourceSets.create("substrait") {
    java.setSrcDirs(listOf(generatedSubstrait))
}
tasks.named(substrait.compileJavaTaskName) { dependsOn(generateSubstrait) }
dependencies {
    add(substrait.implementationConfigurationName, "com.google.protobuf:protobuf-java:$protobufVersion")
}

tasks.withType<JavaCompile>().configureEach {
    if (name != substrait.compileJavaTaskName) {
        options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror"))
    }
}

// The release jars of the distribution package (packaging/spark-jars.sh):
// each line's jar with the native libraries of every platform the package is
// built for, which the package's build makes on each platform. The project
// property nativeLibraries names a directory holding, for each platform
// directory of the binding's resource layout (BundledLibrary.platform()), the
// two libraries and the license texts of the Rust crates built into them
// (rust-crates.txt and rust-crates-jni.txt). A release jar is built only
// with all of them; `build` and the tests never build one.
class NativePlatform(val suffix: String, val format: String, val machine: Int)

val nativePlatforms = linkedMapOf(
    // ELF e_machine values, and the Mach-O CPU type of arm64.
    "linux-x86_64" to NativePlatform("so", "ELF", 0x3e),
    "linux-aarch64" to NativePlatform("so", "ELF", 0xb7),
    "osx-aarch64" to NativePlatform("dylib", "Mach-O", 0x0100000c),
)
val nativeLibraryNames = listOf("connector_api", "connector_api_jni")
val nativeLicenseTexts = listOf("rust-crates.txt", "rust-crates-jni.txt")
val nativeLibraries: Provider<String> = providers.gradleProperty("nativeLibraries")

// The release's version: the repository's one version, of [workspace.package]
// in Cargo.toml, which the connector library reports and the JNI library
// requires of it.
val releaseVersion: String = run {
    val manifest = repositoryRoot.resolve("Cargo.toml").readText()
    val section = manifest.substringAfter("\n[workspace.package]\n").substringBefore("\n[")
    checkNotNull(Regex("""(?m)^version = "([^"]+)"$""").find(section)) {
        "Cargo.toml has no version in [workspace.package]"
    }.groupValues[1]
}

// Fails unless a native library is a shared library of its platform's format
// and architecture, read from its header.
fun checkNativeLibrary(file: File, platform: NativePlatform) {
    val header = ByteArray(20)
    val read = file.inputStream().use { it.readNBytes(header, 0, header.size) }
    fun u16(at: Int) = (header[at].toInt() and 0xff) or ((header[at + 1].toInt() and 0xff) shl 8)
    fun u32(at: Int) = u16(at) or (u16(at + 2) shl 16)
    val (format, machine, shared) = when {
        read < header.size -> Triple("unknown", -1, false)
        // ELFCLASS64, little-endian; e_type ET_DYN.
        u32(0) == 0x464c457f && header[4].toInt() == 2 && header[5].toInt() == 1 ->
            Triple("ELF", u16(18), u16(16) == 3)
        // MH_MAGIC_64; filetype MH_DYLIB.
        u32(0) == 0xfeedfacf.toInt() -> Triple("Mach-O", u32(4), u32(12) == 6)
        else -> Triple("unknown", -1, false)
    }
    if (format != platform.format || machine != platform.machine || !shared) {
        throw GradleException(
            "$file is not a ${platform.format} shared library for machine 0x${platform.machine.toString(16)}: " +
                "$format, machine 0x${machine.toString(16)}, shared $shared",
        )
    }
}

// Fails unless the directory holds exactly the expected files for every
// platform, each library of its platform.
fun checkNativeLibraries(directory: File) {
    val expected = nativePlatforms.flatMap { (name, platform) ->
        nativeLibraryNames.map { "$name/lib$it.${platform.suffix}" } + nativeLicenseTexts.map { "$name/$it" }
    }.toSortedSet()
    val actual = fileTree(directory).files.map { it.relativeTo(directory).invariantSeparatorsPath }.toSortedSet()
    if (actual != expected) {
        throw GradleException(
            "$directory must hold exactly the native libraries and license texts of every platform; " +
                "missing: ${expected - actual}, unexpected: ${actual - expected}",
        )
    }
    for ((name, platform) in nativePlatforms) {
        for (library in nativeLibraryNames) {
            checkNativeLibrary(directory.resolve("$name/lib$library.${platform.suffix}"), platform)
        }
    }
}

// Third-party license texts of what the jars carry that their sources do not
// state: protobuf-java's (BSD-3-Clause, whose Maven artifact carries no
// license text), from the prebuilt protobuf of the same release that the
// development shell names, and Substrait's (Apache-2.0), whose definitions the
// relocated classes are generated from.
val protobufLicense: String? = System.getenv("PROTOBUF_LICENSE_FILE")
val prebuiltProtobufVersion: String = run {
    @Suppress("UNCHECKED_CAST")
    val declaration = groovy.json.JsonSlurper().parse(repositoryRoot.resolve("packaging/dependencies.json")) as Map<String, Any>
    @Suppress("UNCHECKED_CAST")
    val dependencies = declaration["dependencies"] as Map<String, Map<String, Any>>
    dependencies.getValue("protobuf").getValue("version") as String
}

val releaseJars by tasks.registering {
    description = "Assembles the release jars of every Spark line, with the native libraries of every platform."
    group = BasePlugin.BUILD_GROUP
}

for ((line, sparkLine) in sparkLines) {
    val sparkVersion = sparkLine.version
    // spark40, spark41, ...
    val name = "spark" + line.replace(".", "")
    val title = name.replaceFirstChar(Char::titlecase)
    val spark = "org.apache.spark:spark-sql_$scalaBinaryVersion:$sparkVersion"

    val main = sourceSets.create(name) {
        java.setSrcDirs(listOf("src/main/java"))
        resources.setSrcDirs(listOf("src/main/resources"))
        compileClasspath += substrait.output
        runtimeClasspath += substrait.output
    }
    val test = sourceSets.create("${name}Test") {
        java.setSrcDirs(listOf("src/test/java"))
        resources.setSrcDirs(listOf("src/test/resources"))
    }

    dependencies {
        // Spark, with Scala and SLF4J, is on the cluster's classpath.
        add(main.compileOnlyConfigurationName, spark)
        add(main.implementationConfigurationName, project(binding))
        add(main.implementationConfigurationName, "com.google.protobuf:protobuf-java:$protobufVersion")
        // The C Data interface of the line's Arrow, without the Arrow jars it
        // depends on, which Spark provides.
        add(main.implementationConfigurationName, "org.apache.arrow:arrow-c-data:${sparkLine.arrow}") {
            isTransitive = false
        }

        add(test.implementationConfigurationName, spark)
        add(test.implementationConfigurationName, platform("org.junit:junit-bom:5.11.4"))
        add(test.implementationConfigurationName, "org.junit.jupiter:junit-jupiter")
        add(test.runtimeOnlyConfigurationName, "org.junit.platform:junit-platform-launcher")
    }

    // The tests capture Log4j's output through log4j-core, whose class files name annotations
    // that are not on the classpath (bnd, SpotBugs); javac's classfile lint reports those.
    tasks.named<JavaCompile>(test.compileJavaTaskName) {
        options.compilerArgs.add("-Xlint:-classfile")
    }

    val jar = tasks.register<com.github.jengelman.gradle.plugins.shadow.tasks.ShadowJar>("jar$title") {
        description = "Assembles the adapter jar for Spark $line."
        group = BasePlugin.BUILD_GROUP
        archiveBaseName = "scalardb-analytics-connectors-spark-${line}_$scalaBinaryVersion"
        archiveClassifier = ""
        from(main.output, substrait.output)
        // The binding's classes, protobuf, and arrow-c-data, so that one jar
        // goes on Spark's classpath. It carries no native library: the line's
        // release jar (below) adds those of every platform.
        configurations = listOf(project.configurations.getByName(main.runtimeClasspathConfigurationName))
        // Spark and other plugins bring their own protobuf and Substrait
        // classes. arrow-c-data is not relocated: its JNI library binds to its
        // class names, and it works on Spark's own Arrow vectors.
        relocate("com.google.protobuf", "com.scalar.db.analytics.connector.spark.shaded.protobuf")
        relocate("io.substrait.proto", "com.scalar.db.analytics.connector.spark.shaded.substrait")
        exclude("google/protobuf/*.proto", "module-info.class")
        // arrow-c-data is added below, so that its license files do not take
        // the place of the adapter's.
        dependencies {
            exclude(dependency("org.apache.arrow:arrow-c-data:.*"))
        }
        val arrowCData = project.configurations.getByName(main.runtimeClasspathConfigurationName)
            .filter { it.name.startsWith("arrow-c-data-") }
        from(arrowCData.elements.map { files -> files.map { zipTree(it) } }) {
            exclude("META-INF/**")
        }
        from(arrowCData.elements.map { files -> files.map { zipTree(it) } }) {
            include("META-INF/LICENSE", "META-INF/NOTICE")
            eachFile { path = "META-INF/third-party/arrow-c-data/" + sourceName }
            includeEmptyDirs = false
        }
        from(repositoryRoot.resolve("LICENSE")) {
            into("META-INF")
        }
    }

    // The line's release jar: its jar, the native libraries of every platform
    // in the binding's resource layout, and the license texts of what they
    // carry, with sorted entries and no timestamps, so that the same inputs
    // make the same jar on every runner.
    val releaseJar = tasks.register<Jar>("releaseJar$title") {
        description = "Assembles the release jar for Spark $line, with the native libraries of every platform."
        group = BasePlugin.BUILD_GROUP
        destinationDirectory = layout.buildDirectory.dir("release")
        archiveFileName = "scalardb-analytics-connectors-spark-${line}_$scalaBinaryVersion-$releaseVersion.jar"
        isPreserveFileTimestamps = false
        isReproducibleFileOrder = true
        duplicatesStrategy = DuplicatesStrategy.FAIL
        manifest {
            attributes(
                "Implementation-Title" to "ScalarDB Analytics Connectors Spark $line adapter",
                "Implementation-Version" to releaseVersion,
            )
        }
        dependsOn(jar)
        from(jar.map { zipTree(it.archiveFile) }) {
            exclude("META-INF/MANIFEST.MF")
        }
        if (nativeLibraries.isPresent) {
            val directory = file(nativeLibraries.get())
            inputs.dir(directory)
            for ((name, platform) in nativePlatforms) {
                from(directory.resolve(name)) {
                    include(nativeLibraryNames.map { "lib$it.${platform.suffix}" })
                    into("com/scalar/db/analytics/connector/native/$name")
                }
                from(directory.resolve(name)) {
                    include(nativeLicenseTexts)
                    into("META-INF/third-party/native/$name")
                }
            }
        }
        if (protobufLicense != null) {
            from(protobufLicense) {
                into("META-INF/third-party/protobuf")
                rename { "LICENSE" }
            }
        }
        if (substraitProtoDirectory != null) {
            from(File(substraitProtoDirectory).resolveSibling("LICENSE")) {
                into("META-INF/third-party/substrait")
            }
        }
        doFirst {
            if (!nativeLibraries.isPresent) {
                throw GradleException(
                    "a release jar needs -PnativeLibraries=<directory> with the native libraries of every platform",
                )
            }
            checkNativeLibraries(file(nativeLibraries.get()))
            if (protobufLicense == null || !File(protobufLicense).isFile) {
                throw GradleException("PROTOBUF_LICENSE_FILE must name protobuf's license, as the development shell does")
            }
            if (protobufVersion != "4.$prebuiltProtobufVersion") {
                throw GradleException(
                    "protobuf-java $protobufVersion is not of the protobuf release $prebuiltProtobufVersion " +
                        "whose license PROTOBUF_LICENSE_FILE names (packaging/dependencies.json)",
                )
            }
            if (substraitProtoDirectory == null) {
                throw GradleException("SUBSTRAIT_PROTO_DIR must name Substrait's proto directory, as the development shell does")
            }
        }
    }
    releaseJars { dependsOn(releaseJar) }

    // The tests compile and run against the line's jar, as Spark runs it:
    // with the binding, the relocated protobuf and Substrait classes, which
    // the tests use under their relocated names, and arrow-c-data, beside
    // Spark's own protobuf and Arrow.
    test.compileClasspath += files(jar)
    test.runtimeClasspath += files(jar)

    val testTask = tasks.register<Test>("test$title") {
        description = "Runs the tests on Spark $sparkVersion."
        group = LifecycleBasePlugin.VERIFICATION_GROUP
        testClassesDirs = test.output.classesDirs
        classpath = test.runtimeClasspath + files(bundledLibraries)
        dependsOn(bundleNativeLibraries)
        useJUnitPlatform()
        // Loading and initializing the library are once per process, so each
        // test class gets a JVM of its own.
        forkEvery = 1
        jvmArgs(sparkJvmOptions)
        systemProperty("connector.library", connectorLibrary.path)
        // Extracted libraries stay in the build directory.
        systemProperty(
            "scalardb.analytics.connector.extractDirectory",
            layout.buildDirectory.dir("extracted-libraries").get().asFile.path,
        )
        // The fallback for a directory the Spark configuration does not name.
        // Set here so that the tests never see a developer's own values.
        val fallback = layout.buildDirectory.dir("driver-directories-from-environment").get().asFile
        environment("SCALARDB_ANALYTICS_ADBC_DRIVER_DIRECTORY", fallback.resolve("adbc").path)
        environment("SCALARDB_ANALYTICS_ODBC_DRIVER_DIRECTORY", fallback.resolve("odbc").path)
        testLogging {
            events("passed", "skipped", "failed")
            exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
        }
    }

    tasks.named(LifecycleBasePlugin.CHECK_TASK_NAME) { dependsOn(testTask) }
    tasks.named(LifecycleBasePlugin.ASSEMBLE_TASK_NAME) { dependsOn(jar) }
}
