// The repository's Gradle build, run from the repository root with the
// Gradle of the development shell (flake.nix). It has no wrapper: the flake
// is the one place that sets the toolchain's versions, Gradle included.
rootProject.name = "scalardb-analytics-connectors"

// The Java binding of the C API. Its project name is the name of its jar.
include("scalardb-analytics-connector")
project(":scalardb-analytics-connector").projectDir = file("bindings/java")

// The Spark adapter, which depends on the binding as a project. Its project
// name is the base of its jars' names.
include("scalardb-analytics-connectors-spark")
project(":scalardb-analytics-connectors-spark").projectDir = file("adapters/spark")
