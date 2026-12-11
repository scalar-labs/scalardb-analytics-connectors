rootProject.name = "scalardb-analytics-connectors-spark"

// The Java binding is a build of its own (bindings/java), which this build
// includes: the adapter depends on it by coordinates, which Gradle resolves to
// that build's project, and the tests use the native libraries it builds.
includeBuild("../../bindings/java") {
    name = "java-binding"
    dependencySubstitution {
        substitute(module("com.scalar-labs:scalardb-analytics-connector")).using(project(":"))
    }
}
