#!/bin/sh
# End-to-end test of the Spark adapter: the spark-sql CLI of an open-source
# Spark distribution loads the adapter's jar, which initializes the connector
# library itself, and queries the SDK's in-memory test Connector through a
# catalog, as a user would. It needs no server and no Docker.
#
# Usage: e2e.sh <Spark distribution archive> <adapter jar> <test library>
#
# The archive is the spark-<release>-bin-hadoop3.tgz of the jar's Spark line,
# as spark-distribution.sh downloads it; the test unpacks it into a directory
# of its own, where Spark also writes its executors' logs. The jar is either
# the line's release jar of the distribution package, which carries the
# native libraries of every platform, or the development jar of the adapter's
# build, which carries none. The third argument gives the test library
# libconnector_api, with the test Connector:
#
# - for the release jar, the test library's file, such as
#   target/test-library/debug/libconnector_api.dylib, which the adapter opens
#   as `spark.scalardb.analytics.connectors.libraryFile`, with the JNI library
#   the jar carries, as the jar ships;
# - for the development jar, a directory laid out as a jar carries the
#   libraries, the binding's build/bundled-libraries, which holds the test
#   library and libconnector_api_jni; the test packs it into a jar of its own
#   beside the adapter's.
#
# Spark runs on the JDK of JAVA_HOME.
set -eu

# Absolute paths: Spark runs in the test's work directory.
archive=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
jar=$(cd "$(dirname "$2")" && pwd)/$(basename "$2")
if [ -d "$3" ]; then
	natives=$(cd "$3" && pwd)
	library=
else
	library=$(cd "$(dirname "$3")" && pwd -P)/$(basename "$3")
	[ -f "$library" ] || { echo "no test library at $3" >&2; exit 1; }
fi
token=t0ken-of-the-spark-e2e-that-must-not-leak
failures=0

line=$(basename "$jar" | sed -n 's/^scalardb-analytics-connectors-spark-\([0-9]*[.][0-9]*\)_2[.]13\(-[0-9][0-9A-Za-z.+-]*\)\{0,1\}[.]jar$/\1/p')
if [ -z "$line" ]; then
	echo "not an adapter jar: $jar" >&2
	exit 1
fi

# Its physical path, as the JVM logs paths (macOS's temporary directory is
# under a symbolic link).
work=$(cd "$(mktemp -d)" && pwd -P)
trap 'rm -rf "$work"' EXIT
spark=$work/spark
mkdir "$spark"
tar -xzf "$archive" -C "$spark" --strip-components=1
release=$(head -n 1 "$spark/RELEASE")
case $release in
"Spark $line."*) echo "# $release, $("$JAVA_HOME/bin/java" -version 2>&1 | head -n 1)" ;;
*)
	echo "the distribution is not of Spark $line: $release" >&2
	exit 1
	;;
esac
# The libraries: the release jar's JNI library with the test library, or both
# from a jar of their own beside the development jar.
native=com/scalar/db/analytics/connector/native
if [ -n "$library" ]; then
	unzip -Z1 "$jar" | grep -q "^$native/.*connector_api_jni" ||
		{ echo "$jar carries no JNI library; give the bundled libraries' directory instead" >&2; exit 1; }
	jars=$jar
	opened=$library
else
	if unzip -Z1 "$jar" | grep -q "^$native/"; then
		echo "$jar carries native libraries; give the test library's file instead" >&2
		exit 1
	fi
	"$JAVA_HOME/bin/jar" --create --file "$work/natives.jar" -C "$natives" .
	jars=$jar,$work/natives.jar
	opened=$work/extracted/
fi

# The driver's log and the executors' logs, at INFO, and the adapter's at
# DEBUG, so that the test sees every line the adapter writes.
cat >"$spark/conf/log4j2.properties" <<'PROPERTIES'
rootLogger.level = info
rootLogger.appenderRef.stderr.ref = console
appender.console.type = Console
appender.console.name = console
appender.console.target = SYSTEM_ERR
appender.console.layout.type = PatternLayout
appender.console.layout.pattern = %d{HH:mm:ss} %p %c: %m%n%ex
logger.adapter.name = com.scalar.db.analytics.connector
logger.adapter.level = debug
PROPERTIES

# The test Connector needs no drivers, and a developer's own directories stay
# out of the test.
unset SCALARDB_ANALYTICS_ADBC_DRIVER_DIRECTORY SCALARDB_ANALYTICS_ODBC_DRIVER_DIRECTORY

# Runs the SQL file <name>.sql in spark-sql on a master, from the work
# directory, with the adapter's jar and the catalog `cat` of the test
# Connector. Its rows go to <name>.out and the driver's log to <name>.log. A
# failing statement is logged and the next one runs.
run() {
	name=$1
	master=$2
	shift 2
	extract="-Dscalardb.analytics.connector.extractDirectory=$work/extracted"
	(cd "$work" && "$spark/bin/spark-sql" --master "$master" \
		--jars "$jars" \
		--conf spark.ui.enabled=false \
		--conf spark.driver.bindAddress=127.0.0.1 \
		--conf spark.driver.host=127.0.0.1 \
		--conf spark.sql.catalogImplementation=in-memory \
		--conf spark.driver.extraJavaOptions="$extract" \
		--conf spark.executor.extraJavaOptions="$extract" \
		--conf spark.sql.catalog.cat=com.scalar.db.analytics.connector.spark.SparkConnectorCatalog \
		--conf spark.sql.catalog.cat.connector=test \
		--conf spark.sql.catalog.cat.option.label=spark-e2e \
		--conf spark.sql.catalog.cat.option.token="$token" \
		--hiveconf hive.cli.errors.ignore=true \
		${library:+--conf} ${library:+"spark.scalardb.analytics.connectors.libraryFile=$library"} \
		"$@" -S -f "$work/$name.sql" >"$work/$name.out" 2>"$work/$name.log") ||
		{
			echo "not ok - spark-sql failed to run $name.sql"
			tail -n 40 "$work/$name.log"
			failures=$((failures + 1))
		}
}

# The rows of a case: the lines after the marker row `--- <case>` up to the
# next marker.
rows() {
	awk -v marker="--- $1" '$0 == marker { on = 1; next } /^--- / { on = 0 } on' "$work/$2.out"
}

# Compares a case's output with the expected text.
expect() {
	if [ "$2" = "$3" ]; then
		echo "ok - $1"
	else
		echo "not ok - $1"
		printf '  expected:\n%s\n  actual:\n%s\n' "$2" "$3"
		failures=$((failures + 1))
	fi
}

# Checks that a text contains, or does not contain, another.
contains() {
	if printf '%s' "$3" | grep -qF -- "$2"; then found=yes; else found=no; fi
	if [ "$found" = "$4" ]; then
		echo "ok - $1"
	else
		echo "not ok - $1: expected '$2' to be $([ "$4" = yes ] && echo present || echo absent)"
		printf '%s\n' "$3" | tail -n 40
		failures=$((failures + 1))
	fi
}

values=cat.test.public.values
remote=cat.test.public.remote_values

# The test Connector's `values` table holds a row of a value of each column's
# type and a row of nulls. It plans `remote_values`, of the same columns and
# rows, as a SQL Connector plans: the filter remotely unless it compares a
# Float or Double, then the projection; a remote filter on a Blob is
# unsupported. Anything else of a query runs in a local plan.
cat >"$work/local.sql" <<SQL
SELECT '--- complete';
SELECT txt, i32 FROM $remote WHERE i32 = 42;
SELECT '--- complete plan';
EXPLAIN SELECT txt, i32 FROM $remote WHERE i32 = 42;
SELECT '--- partial';
SELECT txt FROM $remote WHERE f64 > 2.0D;
SELECT '--- partial plan';
EXPLAIN SELECT txt FROM $remote WHERE f64 > 2.0D;
SELECT '--- fallback';
SELECT txt FROM $values WHERE i32 = 42 AND b;
SELECT '--- fallback plan';
EXPLAIN SELECT txt FROM $values WHERE i32 = 42 AND b;
SELECT '--- unsupported';
SELECT i32 FROM $remote WHERE blb = X'0102';
SELECT '--- unsupported plan';
EXPLAIN SELECT i32 FROM $remote WHERE blb = X'0102';
SELECT '--- types';
SELECT u64, dec, d, t, ts, u, e FROM $values WHERE i32 IS NOT NULL;
SELECT '--- aggregate';
SELECT count(*), count(i64), sum(i64) FROM $values;
SELECT '--- join';
SELECT v.txt, t.tier FROM $values v JOIN VALUES (42, 'gold'), (7, 'silver') AS t(id, tier)
    ON v.i32 = t.id;
SELECT '--- tables';
SHOW TABLES IN cat.test.public;
SELECT '--- token';
SET spark.sql.catalog.cat.option.token;
SELECT '--- write';
INSERT INTO cat.test.public.orders SELECT * FROM cat.test.public.orders;
SELECT '--- ddl';
DROP TABLE cat.test.public.orders;
SELECT '--- end';
SQL
run local 'local[2]' --conf spark.sql.session.timeZone=UTC

expect "complete pushdown returns the filtered and projected rows" "text	42" "$(rows complete local)"
plan=$(rows 'complete plan' local)
contains "complete pushdown runs no local plan" \
	"PushedPredicates: [i32 IS NOT NULL, i32 = 42], ReadColumns: [i32, txt], LocalPlan: []" "$plan" yes
expect "partial pushdown runs its local filter over remote columns" "text" "$(rows partial local)"
contains "partial pushdown reads the columns the local plan uses" \
	"PushedPredicates: [f64 IS NOT NULL, f64 > 2.0], ReadColumns: [txt, f64], LocalPlan: [Project, Filter]" \
	"$(rows 'partial plan' local)" yes
expect "the fully local fallback returns the rows of its local filter" "text" "$(rows fallback local)"
contains "the fully local fallback runs the filter and the projection locally" \
	"LocalPlan: [Project, Filter]" "$(rows 'fallback plan' local)" yes
expect "an unsupported request falls back to the request without filters" "42" "$(rows unsupported local)"
contains "the request without filters is complete" \
	"PushedPredicates: [], ReadColumns: [i32, blb], LocalPlan: []" "$(rows 'unsupported plan' local)" yes
expect "values arrive as their Spark types" \
	"42	10.50	2026-01-02	10:20:30.123456	2026-01-02 10:20:30	6f1e1c2a-0000-4000-8000-000000000001	pending" \
	"$(rows types local)"
expect "an aggregate counts the rows and the values" "2	1	42" "$(rows aggregate local)"
expect "a join with a Spark table" "text	gold" "$(rows join local)"
expect "the catalog lists the tables" "orders
order_view" "$(rows tables local)"
expect "SET shows the token redacted" \
	"spark.sql.catalog.cat.option.token	*********(redacted)" "$(rows token local)"
contains "every statement ran" "--- end" "$(cat "$work/local.out")" yes
log=$(cat "$work/local.log")
contains "writes are rejected" \
	"Table \`cat\`.\`test\`.\`public\`.\`orders\` does not support append in batch mode" "$log" yes
contains "DDL is rejected" \
	"ScalarDB Analytics catalog cat is read-only: it cannot drop tables" "$log" yes
contains "the driver initializes the library $([ -n "$library" ] && echo 'it is given' || echo 'from the jar')" \
	"Initialized the connector library $opened" "$log" yes

# An executor in a JVM of its own, which restores the remote execution the
# driver adopted and initializes its own library.
cat >"$work/cluster.sql" <<SQL
SELECT '--- partial';
SELECT txt, i32 FROM $remote WHERE f64 > 2.0D;
SELECT '--- complete';
SELECT count(*) FROM $remote WHERE i32 = 42;
SQL
run cluster 'local-cluster[1,1,1024]' --conf spark.executor.memory=512m
expect "an executor in another JVM runs the local plan" "text	42" "$(rows partial cluster)"
expect "an executor in another JVM reads a complete pushdown" "1" "$(rows complete cluster)"
executors=$(cat "$spark"/work/app-*/*/stderr 2>/dev/null || true)
contains "the executor initializes its own library" \
	"INFO com.scalar.db.analytics.connector.spark.SparkConnectorLibrary: Initialized the connector library" \
	"$executors" yes

everything=$(cat "$work"/*.out "$work"/*.log "$spark"/work/app-*/*/std* 2>/dev/null || true)
contains "the token is in no output or log" "$token" "$everything" no
contains "the adapter's DEBUG lines are in the logs" "DEBUG com.scalar.db.analytics.connector" \
	"$everything" yes

if [ "$failures" -ne 0 ]; then
	echo "$failures failed"
	exit 1
fi
