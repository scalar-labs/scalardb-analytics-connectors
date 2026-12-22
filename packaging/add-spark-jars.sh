#!/bin/sh
# Adds the Spark adapter's release jars, which packaging/spark-jars.sh
# assembles once every platform is built, to a platform's distribution
# package: the jars go to spark/, and the license texts each carries under
# META-INF/ to LICENSES/spark/<jar name>/. The package is rewritten in place.
#
#   spark/      scalardb-analytics-connectors-spark-<line>_2.13-<version>.jar,
#               one per Spark line, each with the native libraries of every
#               platform
#
# Usage: add-spark-jars.sh <package .tgz> <jars>
#
# Requires tar, gzip, and unzip.
set -eu

usage="usage: add-spark-jars.sh <package .tgz> <jars>"
package=${1:?$usage}
jars=$(cd "${2:?$usage}" && pwd)
package=$(cd "$(dirname "$package")" && pwd)/$(basename "$package")

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
tar -C "$work" -xzf "$package"
set -- "$work"/*
[ $# -eq 1 ] || { echo "$package must hold exactly one top-level directory" >&2; exit 1; }
home=$1
[ ! -e "$home/spark" ] || { echo "$package already holds spark/" >&2; exit 1; }

set -- "$jars"/scalardb-analytics-connectors-spark-*.jar
[ -f "$1" ] || { echo "no Spark adapter jar in $jars" >&2; exit 1; }
mkdir -p "$home/spark" "$home/LICENSES/spark"
for jar in "$@"; do
	base=$(basename "$jar" .jar)
	cp "$jar" "$home/spark/"
	mkdir "$work/licenses"
	unzip -q -d "$work/licenses" "$jar" META-INF/LICENSE 'META-INF/third-party/*'
	mv "$work/licenses/META-INF" "$home/LICENSES/spark/$base"
	rmdir "$work/licenses"
done

tar -C "$work" -czf "$package.tmp" "$(basename "$home")"
mv "$package.tmp" "$package"
echo "$package"
