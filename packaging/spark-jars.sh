#!/bin/sh
# Assembles the Spark adapter's release jars, one per Spark line of
# adapters/spark/build.gradle.kts, each with the native libraries of every
# platform the package is built for, from what packaging/package.sh wrote on
# each platform into target/dist/spark-natives/:
#
#   <natives>/linux-x86_64/   libconnector_api.so, libconnector_api_jni.so,
#   <natives>/linux-aarch64/  rust-crates.txt, rust-crates-jni.txt
#   <natives>/osx-aarch64/    libconnector_api.dylib, libconnector_api_jni.dylib,
#                             rust-crates.txt, rust-crates-jni.txt
#
# The adapter's build (`releaseJars`) fails unless every platform's two
# libraries, of its architecture, and their license texts are there, and puts
# them in each jar in the Java binding's resource layout. The jars land in
# <output>, as scalardb-analytics-connectors-spark-<line>_2.13-<version>.jar,
# for packaging/add-spark-jars.sh to add to each platform's package.
#
# Usage: spark-jars.sh <natives> <output>
#
# Requires Gradle with the JDK 17 toolchain, and SUBSTRAIT_PROTO_DIR and
# PROTOBUF_LICENSE_FILE; the flake's spark-package shell provides them.
set -eu

root=$(cd "$(dirname "$0")/.." && pwd)
usage="usage: spark-jars.sh <natives> <output>"
natives=$(cd "${1:?$usage}" && pwd)
output=${2:?$usage}

# Only the jars of this build, whatever an earlier one left.
rm -rf "$root/adapters/spark/build/release"
(cd "$root" && gradle --console=plain :scalardb-analytics-connectors-spark:releaseJars -PnativeLibraries="$natives")
mkdir -p "$output"
for jar in "$root"/adapters/spark/build/release/*.jar; do
	cp "$jar" "$output/"
	echo "$output/$(basename "$jar")"
done
