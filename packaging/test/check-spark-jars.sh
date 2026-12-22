#!/bin/sh
# Checks the Spark adapter's jars in an unpacked distribution package, on the
# platform the package is for. check-package.sh runs it; it also runs alone.
#
# 1. spark/ holds one jar per Spark line of adapters/spark/build.gradle.kts,
#    each named with the package's version, which its manifest also states.
# 2. Each jar carries exactly the two native libraries of each platform,
#    linux-x86_64, linux-aarch64, and osx-aarch64, in the Java binding's
#    resource layout, each a shared library of its platform's format and
#    architecture (read from its header, so on every host), and every jar the
#    same ones.
# 3. Nothing of the tests: no library built with the SDK's test Connector,
#    whose source file names and table names it would carry; no class of the
#    adapter's or the binding's tests; no JUnit; no other native library than
#    those and arrow-c-data's own.
# 4. The license texts, in each jar and in the package's LICENSES/spark/.
# 5. The libraries the running platform can inspect load only system
#    libraries, since the binding extracts each on its own, and search for
#    nothing else. On Linux, both Linux platforms' need no glibc newer than
#    the 2.28 baseline; on macOS, they need no macOS newer than the package's
#    lib/libconnector_api.dylib does.
# 6. On the JVM, with each jar alone on the classpath, the binding loads the
#    jar's library of the running platform (packaging/test/LoadSparkJar.java)
#    and initializes it: it reports the package's version and connectors, all
#    of which the package's lib/libconnector_api has too, and not the test
#    Connector.
#
# Usage: check-spark-jars.sh <unpacked package directory>
#
# Requires unzip and a JDK's java on PATH; on Linux, readelf; on macOS, otool.
# Prints TAP lines and exits non-zero when a check fails.
set -eu

root=$(cd "$(dirname "$0")/../.." && pwd)
home=$(cd "${1:?usage: check-spark-jars.sh <unpacked package directory>}" && pwd)
name=$(basename "$home")
platform=${name##*-}
version=${name%-*}
version=${version#scalardb-analytics-connectors-}
# Its physical path, as the binding reports the file it opened (macOS's
# temporary directory is under a symbolic link).
work=$(cd "$(mktemp -d)" && pwd -P)
trap 'rm -rf "$work"' EXIT
failures=0

ok() { echo "ok - $1"; }
fail() {
	echo "not ok - $1" >&2
	failures=$((failures + 1))
}
# Records a check: check <description> <details>; empty details pass.
check() {
	if [ -z "$2" ]; then
		ok "$1"
	else
		fail "$1"
		printf '%s\n' "$2" | sed 's/^/  /' >&2
	fi
}

case "$platform" in
osx_arm64) suffix=dylib resources=osx-aarch64 ;;
linux_amd64) suffix=so resources=linux-x86_64 ;;
linux_arm64) suffix=so resources=linux-aarch64 ;;
*) echo "$name is not named as a package" >&2; exit 1 ;;
esac
native=com/scalar/db/analytics/connector/native

# The format and machine of a library, from its header: ELF x86-64 or AArch64
# shared objects, Mach-O arm64 dylibs, or "unknown". od prints the bytes as
# unsigned decimals.
machine() {
	# shellcheck disable=SC2046 # one parameter per byte
	set -- $(od -An -v -tu1 -N20 "$1")
	if [ $# -lt 20 ]; then
		echo unknown
	elif [ "$1 $2 $3 $4 $5 $6" = "127 69 76 70 2 1" ] && [ "${17} ${18}" = "3 0" ]; then
		case "${19} ${20}" in
		"62 0") echo elf-x86_64 ;;
		"183 0") echo elf-aarch64 ;;
		*) echo unknown ;;
		esac
	elif [ "$1 $2 $3 $4" = "207 250 237 254" ] && [ "$5 $6 $7 $8" = "12 0 0 1" ] && [ "${13} ${14} ${15} ${16}" = "6 0 0 0" ]; then
		echo macho-arm64
	else
		echo unknown
	fi
}

# 1. One jar per line, with the package's version.
lines=$(sed -n 's/^ *"\([0-9.]*\)" to SparkLine(.*/\1/p' "$root/adapters/spark/build.gradle.kts")
[ -n "$lines" ] || { echo "no Spark line in adapters/spark/build.gradle.kts" >&2; exit 1; }
expected=$(for line in $lines; do echo "scalardb-analytics-connectors-spark-${line}_2.13-$version.jar"; done | sort)
actual=$(cd "$home/spark" 2>/dev/null && find . -type f | sed 's|^\./||' | sort || true)
check "spark/ holds the jar of each Spark line ($(printf '%s\n' "$lines" | tr '\n' ' ' | sed 's/ $//')) of version $version" \
	"$([ "$expected" = "$actual" ] || printf 'expected:\n%s\nactual:\n%s' "$expected" "$actual")"

# The test classes of the adapter and the binding, as jar entries.
test_classes=$(cd "$root/adapters/spark/src/test/java" && find . -name '*.java'
cd "$root/bindings/java/src/test/java" && find . -name '*.java')
test_classes=$(printf '%s\n' "$test_classes" | sed 's|^\./||; s|\.java$||')

first=
for jar in $(printf '%s\n' "$expected"); do
	file=$home/spark/$jar
	[ -f "$file" ] || continue
	base=${jar%.jar}
	unzip -Z1 "$file" >"$work/$base.entries"

	manifest=$(unzip -p "$file" META-INF/MANIFEST.MF | tr -d '\r' | sed -n 's/^Implementation-Version: //p')
	check "$jar: its manifest states version $version" \
		"$([ "$manifest" = "$version" ] || echo "Implementation-Version: $manifest")"

	# 2. The native libraries.
	want=$(for directory in linux-x86_64 linux-aarch64; do
		echo "$native/$directory/libconnector_api.so"
		echo "$native/$directory/libconnector_api_jni.so"
	done
	echo "$native/osx-aarch64/libconnector_api.dylib"
	echo "$native/osx-aarch64/libconnector_api_jni.dylib")
	have=$(grep "^$native/" "$work/$base.entries" | grep -v '/$' || true)
	check "$jar: carries the two native libraries of each platform, and nothing else there" \
		"$([ "$(printf '%s\n' "$want" | sort)" = "$(printf '%s\n' "$have" | sort)" ] ||
			printf 'expected:\n%s\nactual:\n%s' "$want" "$have")"
	mkdir -p "$work/$base"
	unzip -q -o -d "$work/$base" "$file" "$native/*"
	wrong=
	for entry in $want; do
		library=$work/$base/$entry
		case "$entry" in
		*/linux-x86_64/*) arch=elf-x86_64 ;;
		*/linux-aarch64/*) arch=elf-aarch64 ;;
		*/osx-aarch64/*) arch=macho-arm64 ;;
		esac
		if [ ! -f "$library" ]; then
			wrong="$wrong${wrong:+
}$entry: missing"
		elif [ "$(machine "$library")" != "$arch" ]; then
			wrong="$wrong${wrong:+
}$entry: $(machine "$library"), not $arch"
		fi
	done
	check "$jar: each native library is a shared library of its platform's architecture" "$wrong"
	if [ -z "$first" ]; then
		first=$base
	else
		check "$jar: its native libraries are those of $first.jar" \
			"$(diff -r "$work/$first/$native" "$work/$base/$native" 2>&1 || true)"
	fi

	# 3. Nothing of the tests. A library with the test Connector names its
	# source file in panic locations and its tables in the static
	# information; release and debug builds alike.
	marked=
	for entry in $want; do
		if [ -f "$work/$base/$entry" ] &&
			LC_ALL=C grep -a -q -e 'test_connector\.rs' -e 'remote_values' -e 'check-blocks' "$work/$base/$entry"; then
			marked="$marked${marked:+
}$entry"
		fi
	done
	check "$jar: no native library carries the SDK's test Connector" "$marked"
	stray=$(printf '%s\n' "$test_classes" | while read -r class; do
		grep -F -x -e "$class.class" "$work/$base.entries" || true
		grep -F -e "$class\$" "$work/$base.entries" | grep '\.class$' || true
	done
	grep -e '^org/junit/' -e '^junit/' -e 'misbehaving' "$work/$base.entries" || true
	grep -E '\.(so|dylib|jnilib|dll)$' "$work/$base.entries" | grep -v -e "^$native/" -e '^arrow_cdata_jni/' || true)
	check "$jar: no test class, JUnit, misbehaving library, or other native library" "$stray"

	# 4. License texts.
	missing=
	for license in META-INF/LICENSE META-INF/third-party/arrow-c-data/LICENSE META-INF/third-party/arrow-c-data/NOTICE \
		META-INF/third-party/protobuf/LICENSE META-INF/third-party/substrait/LICENSE \
		META-INF/third-party/native/linux-x86_64/rust-crates.txt META-INF/third-party/native/linux-x86_64/rust-crates-jni.txt \
		META-INF/third-party/native/linux-aarch64/rust-crates.txt META-INF/third-party/native/linux-aarch64/rust-crates-jni.txt \
		META-INF/third-party/native/osx-aarch64/rust-crates.txt META-INF/third-party/native/osx-aarch64/rust-crates-jni.txt; do
		grep -q -F -x "$license" "$work/$base.entries" || missing="$missing${missing:+
}$license in the jar"
		[ -s "$home/LICENSES/spark/$base/${license#META-INF/}" ] || missing="$missing${missing:+
}LICENSES/spark/$base/${license#META-INF/}"
	done
	check "$jar: its license texts are in the jar and in LICENSES/spark/$base/" "$missing"
done

# 5. What the running platform can inspect of the native libraries.
if [ -n "$first" ]; then
	references=
	case "$(uname -s)" in
	Darwin)
		packaged=$(otool -l "$home/lib/libconnector_api.dylib" | awk '/minos/ { print $2; exit }')
		for library in "$work/$first/$native/osx-aarch64"/*.dylib; do
			file=$(basename "$library")
			id=$(otool -D "$library" | tail -n 1)
			[ "$id" = "@rpath/$file" ] || references="$references${references:+
}$file is named $id"
			for reference in $(otool -L "$library" | tail -n +2 | awk '{ print $1 }'); do
				case "$reference" in
				/usr/lib/* | /System/Library/* | "$id") ;;
				*) references="$references${references:+
}$file references $reference" ;;
				esac
			done
			for rpath in $(otool -l "$library" | awk '/cmd LC_RPATH/ { getline; getline; print $2 }'); do
				case "$rpath" in
				@loader_path | @loader_path/*) ;;
				*) references="$references${references:+
}$file searches $rpath" ;;
				esac
			done
			minos=$(otool -l "$library" | awk '/minos/ { print $2; exit }')
			newest=$(printf '%s\n%s\n' "$minos" "$packaged" | sort -t . -k 1,1n -k 2,2n -k 3,3n | tail -n 1)
			[ "$newest" = "$packaged" ] || references="$references${references:+
}$file needs macOS $minos, newer than lib/libconnector_api.dylib's $packaged"
		done
		check "the macOS libraries load only system libraries and need no newer macOS than lib/'s" "$references"
		;;
	Linux)
		for library in "$work/$first/$native/linux-x86_64"/*.so "$work/$first/$native/linux-aarch64"/*.so; do
			file=${library#"$work/$first/$native/"}
			for needed in $(readelf -d "$library" | awk '/\(NEEDED\)/ { gsub(/[][]/, "", $5); print $5 }'); do
				case "$needed" in
				libc.so.6 | libm.so.6 | libdl.so.2 | libpthread.so.0 | librt.so.1 | libresolv.so.2 | libgcc_s.so.1 | libstdc++.so.6 | ld-linux-*.so.*) ;;
				*) references="$references${references:+
}$file needs $needed" ;;
				esac
			done
			for rpath in $(readelf -d "$library" | awk '/\((RPATH|RUNPATH)\)/ { gsub(/[][]/, "", $5); print $5 }' | tr ':' ' '); do
				# shellcheck disable=SC2016 # the literal $ORIGIN
				case "$rpath" in
				'$ORIGIN' | '$ORIGIN'/*) ;;
				*) references="$references${references:+
}$file searches $rpath" ;;
				esac
			done
			# readelf reads either architecture; the versions a library needs.
			for symbol in $(readelf -V -W "$library" | grep -o 'GLIBC_[0-9.]*' | sort -u); do
				newest=$(printf '%s\nGLIBC_2.28\n' "$symbol" | sort -V | tail -n 1)
				[ "$newest" = GLIBC_2.28 ] || references="$references${references:+
}$file uses $symbol"
			done
		done
		check "the Linux libraries load only system libraries and need no glibc newer than 2.28" "$references"
		;;
	esac
fi

# 6. The JVM loads each jar's library of this platform. A JVM opens one
# library file, so each load runs in a JVM of its own.
load() {
	java -Dscalardb.analytics.connector.extractDirectory="$work/extracted" \
		-cp "$1" "$root/packaging/test/LoadSparkJar.java" "$2"
}
# The connectors of the package's own library, for comparison.
packaged=
if [ -n "$first" ] && packaged=$(load "$home/spark/$first.jar" "$home/lib/libconnector_api.$suffix" 2>"$work/packaged.log"); then
	packaged=$(printf '%s\n' "$packaged" | sed -n 's/^connectors=//p' | tr ',' '\n' | sort)
else
	fail "the jar's JNI library opens the package's lib/libconnector_api.$suffix"
	sed 's/^/  /' "$work/packaged.log" >&2 || true
fi
for jar in $(printf '%s\n' "$expected"); do
	[ -f "$home/spark/$jar" ] || continue
	if ! output=$(load "$home/spark/$jar" bundled 2>"$work/load.log"); then
		fail "$jar: the JVM loads and initializes its library for $resources"
		sed 's/^/  /' "$work/load.log" >&2
		continue
	fi
	ok "$jar: the JVM loads and initializes its library for $resources"
	opened=$(printf '%s\n' "$output" | sed -n 's/^file=//p')
	reported=$(printf '%s\n' "$output" | sed -n 's/^version=//p')
	connectors=$(printf '%s\n' "$output" | sed -n 's/^connectors=//p' | tr ',' '\n' | sort)
	case "$opened" in
	"$work"/extracted/*/libconnector_api.$suffix)
		problem=$(cmp "$opened" "$work/${jar%.jar}/$native/$resources/libconnector_api.$suffix" 2>&1 || true)
		;;
	*) problem="opened $opened" ;;
	esac
	check "$jar: the library opened is the one the jar carries" "$problem"
	check "$jar: its library reports version $version" \
		"$([ "$reported" = "$version" ] || echo "reported $reported")"
	extra=$(printf '%s\n' "$connectors" | grep -v -x -F -e "$(printf '%s\n' "$packaged")" || true)
	problem=
	[ -n "$packaged" ] || problem="lib/'s connectors are unknown"
	[ -n "$connectors" ] || problem="${problem:+$problem; }no connectors"
	printf '%s\n' "$connectors" | grep -q -x -e test && problem="${problem:+$problem; }the test Connector"
	[ -z "$extra" ] || problem="${problem:+$problem; }not in lib/: $extra"
	check "$jar: its library has connectors ($(printf '%s\n' "$connectors" | tr '\n' ' ' | sed 's/ $//')), all of lib/'s library, and no test Connector" "$problem"
done

[ "$failures" -eq 0 ] || { echo "$failures Spark jar check(s) failed" >&2; exit 1; }
