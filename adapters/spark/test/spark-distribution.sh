#!/bin/sh
# Downloads the open-source Spark distribution of one of the adapter's Spark
# lines, for the end-to-end test (e2e.sh), and prints the path of its archive.
#
# Usage: spark-distribution.sh <line> <directory>
#
# The line's release is the one the adapter's build compiles and tests against
# (`sparkLines` in adapters/spark/build.gradle.kts). Its archive,
# spark-<release>-bin-hadoop3.tgz, is downloaded from the Apache archive, which
# keeps every release (the mirrors keep only the latest ones), into
# <directory>, unless the directory already holds it, and is checked against
# the SHA-512 below, the one the Apache archive publishes with it. A release
# without a checksum here fails: add its checksum when changing a release.
set -eu

line=$1
directory=$2

build="$(dirname "$0")/../build.gradle.kts"
pattern=$(printf '%s' "$line" | sed 's/[.]/[.]/g')
release=$(sed -n "s/^ *\"$pattern\" to SparkLine(\"\([0-9.]*\)\".*/\1/p" "$build")
if [ -z "$release" ]; then
	echo "$build has no Spark line $line" >&2
	exit 1
fi
case $release in
4.0.5) sha512=c36f0e8445513d3d746d20aa051787f417477a2550b002bb4e4c3797e6152a6a04cce7121344cd11511e18642c852ca5893e872564a207ee9d8d3befe6309b20 ;;
4.1.4) sha512=1461b6c425d290913e7be97bfec738abc843c663d177dc57e32b82874d20144ed67dcca692a57efc4e5b40d2f001ee0e9e0d2d7b088ae58f5378ecac92739076 ;;
*)
	echo "no checksum of the Spark $release distribution in $0" >&2
	exit 1
	;;
esac

# Checks a file against the release's checksum.
verify() {
	if command -v sha512sum >/dev/null 2>&1; then
		printf '%s  %s\n' "$sha512" "$1" | sha512sum -c --status -
	else
		printf '%s  %s\n' "$sha512" "$1" | shasum -a 512 -c --status -
	fi
}

name=spark-$release-bin-hadoop3.tgz
archive=$directory/$name
if [ ! -f "$archive" ] || ! verify "$archive"; then
	mkdir -p "$directory"
	curl -fsSL --retry 3 -o "$archive.part" "https://archive.apache.org/dist/spark/spark-$release/$name"
	if ! verify "$archive.part"; then
		echo "the downloaded $name does not have its checksum" >&2
		exit 1
	fi
	mv "$archive.part" "$archive"
fi
printf '%s\n' "$archive"
