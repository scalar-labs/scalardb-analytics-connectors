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
        // goes on Spark's classpath. The connector library is not in it yet:
        // the distribution package's build, which builds it for every
        // platform, adds it (#69).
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
