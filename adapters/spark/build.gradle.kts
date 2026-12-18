// The Spark adapter: one jar per Spark release line, each compiled and tested
// against that line, from the same sources. It calls the connector library
// through the Java binding (bindings/java), a project of the same root build
// (settings.gradle.kts at the repository root).

plugins {
    // No main or test source set: each Spark line has its own (below).
    `java-base`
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
// against. Adding a line is one entry here; CI builds every line.
val sparkLines = linkedMapOf(
    "4.0" to "4.0.5",
    "4.1" to "4.1.4",
)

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

tasks.withType<JavaCompile>().configureEach {
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror"))
}

for ((line, sparkVersion) in sparkLines) {
    // spark40, spark41, ...
    val name = "spark" + line.replace(".", "")
    val title = name.replaceFirstChar(Char::titlecase)
    val spark = "org.apache.spark:spark-sql_$scalaBinaryVersion:$sparkVersion"

    val main = sourceSets.create(name) {
        java.setSrcDirs(listOf("src/main/java"))
        resources.setSrcDirs(listOf("src/main/resources"))
    }
    val test = sourceSets.create("${name}Test") {
        java.setSrcDirs(listOf("src/test/java"))
        resources.setSrcDirs(listOf("src/test/resources"))
        compileClasspath += main.output
        runtimeClasspath += main.output
    }

    dependencies {
        // Spark, with Scala and SLF4J, is on the cluster's classpath.
        add(main.compileOnlyConfigurationName, spark)
        add(main.implementationConfigurationName, project(binding))

        add(test.implementationConfigurationName, spark)
        add(test.implementationConfigurationName, project(binding))
        add(test.implementationConfigurationName, platform("org.junit:junit-bom:5.11.4"))
        add(test.implementationConfigurationName, "org.junit.jupiter:junit-jupiter")
        add(test.runtimeOnlyConfigurationName, "org.junit.platform:junit-platform-launcher")
    }

    // The tests capture Log4j's output through log4j-core, whose class files name annotations
    // that are not on the classpath (bnd, SpotBugs); javac's classfile lint reports those.
    tasks.named<JavaCompile>(test.compileJavaTaskName) {
        options.compilerArgs.add("-Xlint:-classfile")
    }

    val runtimeClasspath = configurations.getByName(main.runtimeClasspathConfigurationName)
    val jar = tasks.register<Jar>("jar$title") {
        description = "Assembles the adapter jar for Spark $line."
        group = BasePlugin.BUILD_GROUP
        archiveBaseName = "scalardb-analytics-connectors-spark-${line}_$scalaBinaryVersion"
        from(main.output)
        // The binding's classes, which have no dependencies of their own, so
        // that one jar goes on Spark's classpath. The native libraries are not
        // in it yet: the distribution package's build, which builds them for
        // every platform, adds them (#69).
        from(runtimeClasspath.elements.map { files -> files.map { zipTree(it) } }) {
            exclude("META-INF/MANIFEST.MF")
        }
        from(repositoryRoot.resolve("LICENSE")) {
            into("META-INF")
        }
        duplicatesStrategy = DuplicatesStrategy.FAIL
    }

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
