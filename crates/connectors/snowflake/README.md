# Snowflake connector

The Snowflake connector reads Snowflake through a virtual warehouse with the
ADBC Driver Foundry Snowflake driver (ADBC access). It reads each database's
`INFORMATION_SCHEMA`, and `SHOW ... KEYS` for key columns, and maps
Snowflake types by its [type mapping](#type-mapping).

The connector has not yet run against an account. What the driver does was
read from its source and its dependencies at the shipped version, and what
Snowflake returns from its documentation. What neither settles is marked as
to verify, and [Known limitations](#known-limitations) lists each item; the
[conformance suite](#tests) checks them once it runs.

## Data Source access

| Item | Value |
| --- | --- |
| ADBC driver | `adbc_driver_snowflake`, the ADBC Driver Foundry Driver for Snowflake, loaded through its driver manifest `adbc_driver_snowflake.toml` in the library's ADBC driver directory |
| Supported driver versions | `>=1.16.0, <1.17.0` |
| Connection options | `account`, `user`, `password` (secret), `token` (secret), `private_key` (secret), `warehouse`, `role`, and `database` |
| Fixed session settings | `ALTER SESSION SET TIMEZONE = 'UTC', QUOTED_IDENTIFIERS_IGNORE_CASE = FALSE, ABORT_DETACHED_QUERY = TRUE`, run when a session opens |
| Fixed driver options | `use_high_precision=true`, `max_timestamp_precision=nanoseconds_error_on_overflow`, `disable_telemetry=true`, `stream_retry_enabled=false` |

`account` is the account identifier, such as `myorg-myaccount`, or a legacy
locator with its region, such as `xy12345.us-east-2.aws`, without
`.snowflakecomputing.com`; the driver reaches
`<account>.snowflakecomputing.com`. `user` is the login name. The connector
authenticates with exactly one of:

- `password`, as Snowflake authentication (`auth_snowflake`);
- `token`, a programmatic access token (`auth_pat`);
- `private_key`, an unencrypted PKCS#8 RSA private key in PEM, beginning
  with `-----BEGIN PRIVATE KEY-----`, for key-pair authentication
  (`auth_jwt`).

Any other combination, a host name given as `account`, or another key, such
as an encrypted key, a PKCS#1 `RSA PRIVATE KEY`, or a key of another
algorithm, is `invalid settings`. The connector checks the key's algorithm
itself because the driver assumes RSA without checking: another key type
panics inside the driver, which then refuses every call for the rest of the
process. Encrypted keys are not accepted because the driver would send the
passphrase to Snowflake as a session parameter; decrypt the key before
passing it. An RSA key the driver still cannot read is `invalid settings`
when the Data Source opens. OAuth,
SSO, workload identity federation, and multi-factor authentication are not
offered. Key-pair authentication is what Snowflake recommends for service
users; Snowflake is phasing out sign-ins with a password alone.

`warehouse` and `role` are optional: without them, the user's default
warehouse and role apply. A warehouse is needed in practice: every query of
a session without one fails with error 606, `No active warehouse selected`,
which is `invalid settings`. A `warehouse` that does not exist or the role
may not use fails opening the session, also as `invalid settings`, and a
`role` not granted to the user as `permission denied`.

`database` limits the namespace list and the table list to one database. It
is compared exactly with the stored name, without case folding, so give the
name as stored: upper case for a database created without quotes.
`database=sales` lists nothing for `SALES`. It does not limit the table
metadata request, and generated SQL qualifies every table with its database,
so it is not passed to the driver. It is a setting of the Data Source.

The connection options map to the driver's options in one function,
`SnowflakeOptions::driver_options`: `adbc.snowflake.sql.account`, `username`,
`adbc.snowflake.sql.auth_type`, `password`,
`adbc.snowflake.sql.client_option.auth_token`,
`adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_value`,
`adbc.snowflake.sql.warehouse`, and `adbc.snowflake.sql.role`.
The library's connection timeout becomes the driver's `login_timeout`, which
limits logging in, retries included. It does not become the driver's
`client_timeout`, which limits every HTTP request of the session: query
requests, which Snowflake holds while a query runs, and result downloads
would fail once it passed.

The fixed driver options make `NUMBER` values arrive as `Decimal128` of
their declared precision and scale rather than as integers or floating-point
numbers; make timestamps of precision 7 to 9 arrive in nanoseconds and fail
the read when a value lies outside the nanosecond range, 1677 to 2262,
rather than overflow; turn off the driver's usage telemetry; and fail a read
whose result download fails rather than retry it from the start, which
could deliver rows twice.

The connector runs the session settings as one statement when a session
opens. Each ADBC connection of the driver holds one gosnowflake connection,
and so one Snowflake session, for its lifetime, which keeps the settings for
every later statement. `TIMEZONE` makes `TIMESTAMP_LTZ` values arrive
labelled UTC; their instants do not depend on it.
`QUOTED_IDENTIFIERS_IGNORE_CASE` keeps the case of the quoted names in
generated SQL even where an account sets the parameter to `TRUE`.
`ABORT_DETACHED_QUERY` makes Snowflake stop a query whose client is gone,
rather than run it to its end. Generated literals depend on none of them;
`STATEMENT_TIMEOUT_IN_SECONDS` is not set, since reads are stopped by
cancellation.

The driver is identified by its driver manifest, which declares its name and
version, without `GetInfo`, as for every ADBC Driver Foundry driver
([Data Source access](../../../docs/connector-sdk.md)).

### Warehouse and cost

Every query runs on the warehouse, including the metadata requests'
`INFORMATION_SCHEMA` queries; the database list and the key listings use
`SHOW` commands, which do not. A suspended warehouse resumes for the first
query, which takes seconds for a standard warehouse, and bills at least 60
seconds of credits for each resume; it then runs, and bills, until it
suspends itself after its auto-suspend time. Listing, reading table
metadata, and planning a read therefore wake the warehouse too.

### Network

Small results arrive in the query's response; larger ones are chunks the
driver downloads from presigned URLs of the account's cloud storage, such as
Amazon S3, Azure Blob Storage, or Google Cloud Storage, so the client must
reach that storage as well as `<account>.snowflakecomputing.com`. gosnowflake
checks the revocation of Snowflake's certificates with OCSP, failing open
when the responder cannot be reached. All of these requests honour
`HTTPS_PROXY`, `HTTP_PROXY`, and `NO_PROXY`, read once, when the driver
loads.

On its first login in a process, gosnowflake probes the metadata endpoints
of AWS, Azure, and Google Cloud, such as `169.254.169.254`, for 200
milliseconds to report the platform it runs on. Setting the environment
variable `SNOWFLAKE_DISABLE_PLATFORM_DETECTION=true` before the library
loads turns this off.

## Dependencies

| Dependency | Used for | Ships with the connector | Tested versions |
| --- | --- | --- | --- |
| ADBC Driver Foundry Driver for Snowflake (Apache-2.0) | Data Source access | Yes | None: no account has been tested |

The driver is one self-contained shared library, built from Go with
gosnowflake, Apache Arrow for Go, and Go's own TLS, that references only
system libraries. Its bundled license file lists the licenses of the 82
modules it contains, all permissive: Apache-2.0, BSD-3-Clause, MIT,
BSD-2-Clause, and the GNU all-permissive license; none requires its source
code to be available. The package and the development shell take it from
the release's archives on `dbc-cdn.columnar.tech`
(`adbc-drivers/snowflake`, tag `go/v1.16.0`), as for the MySQL driver. No
build is published for macOS x86_64. Exceptions: none. No dependency is
installed by the user.

## Source metadata

The source metadata of a table is the JSON document of `SnowflakeTable`,
whose rustdoc defines its fields. It holds what Snowflake shows the
session's role about the table:

| Item | From |
| --- | --- |
| `database`, `schema`, `name`, `table_type`, `transient`, `dynamic`, `iceberg`, `hybrid`, `comment` | `INFORMATION_SCHEMA.TABLES`: `TABLE_CATALOG`, `TABLE_SCHEMA`, `TABLE_NAME`, `TABLE_TYPE`, `IS_TRANSIENT`, `IS_DYNAMIC`, `IS_ICEBERG`, `IS_HYBRID`, `COMMENT` |
| `columns`: `name`, `ordinal_position`, `nullable`, `data_type`, `numeric_precision`, `numeric_scale`, `datetime_precision`, `character_maximum_length`, `character_octet_length`, `collation_name`, `comment` | `INFORMATION_SCHEMA.COLUMNS` |
| `primary_key`, `unique_keys`: `name`, `columns`, `rely` | `SHOW PRIMARY KEYS IN SCHEMA` and `SHOW UNIQUE KEYS IN SCHEMA` |
| `foreign_keys`: `name`, `columns`, `referenced`, `rely` | `SHOW IMPORTED KEYS IN SCHEMA` |

Not read: owners, creation and alteration times, row counts, and sizes,
which change without a change of the table's definition; view definitions;
clustering keys; and identifiers, which `INFORMATION_SCHEMA` does not offer
(only `ACCOUNT_USAGE` has table IDs, hours late). Table and column comments
are read, since a comment is part of the table's definition: a `COMMENT ON`
changes the source metadata.

Table metadata derives from the document without settings:

- the kind from `table_type` and `dynamic`: a `BASE TABLE` is a table, or
  the kind `DYNAMIC TABLE` when it is dynamic, since Snowflake maintains its
  rows from its query; an `EVENT TABLE` is a table, an `EXTERNAL TABLE` an
  external table, a `VIEW` (secure ones too) a view, and every other type,
  such as `MATERIALIZED VIEW`, another kind in its own term. Transient,
  Iceberg, and hybrid tables are tables, with their flags in the document;
- a column's ordinal is `ordinal_position`, which counts from 1, and its
  nullability is `nullable`, from `IS_NULLABLE`; Snowflake enforces
  `NOT NULL`;
- primary, unique, and foreign keys are enforced on hybrid tables and only
  declared on other tables, so they are returned as enforced only on hybrid
  tables. A foreign key whose referenced table and columns `SHOW IMPORTED
  KEYS` does not name leaves the constraints missing;
- no columns are hidden: `INFORMATION_SCHEMA` shows every column of a table
  it shows, and masking and row access policies change values, not columns.

An example, `SALES.PUBLIC.ORDERS`, built from `INFORMATION_SCHEMA` and
`SHOW` rows as the unit tests build them; no document has been read from an
account yet:

```json
{
  "database": "SALES",
  "schema": "PUBLIC",
  "name": "ORDERS",
  "table_type": "BASE TABLE",
  "transient": false,
  "dynamic": false,
  "iceberg": false,
  "hybrid": false,
  "comment": "All orders",
  "columns": [
    { "name": "ID", "ordinal_position": 1, "nullable": false,
      "data_type": "NUMBER", "numeric_precision": 38, "numeric_scale": 0,
      "datetime_precision": null, "character_maximum_length": null,
      "collation_name": null, "comment": null },
    { "name": "NOTE", "ordinal_position": 2, "nullable": true,
      "data_type": "TEXT", "numeric_precision": null, "numeric_scale": null,
      "datetime_precision": null, "character_maximum_length": 100,
      "collation_name": "en-ci", "comment": null }
  ],
  "primary_key": { "name": "ORDERS_PK", "columns": ["ID"], "rely": false },
  "unique_keys": [],
  "foreign_keys": []
}
```

The document's shape can change between connector versions; a stored
document is compared by restoring it to the `SnowflakeTable` of the version
that compares it.

### Namespaces and tables

A namespace is a database and a schema, `[database, schema]`, and a table is
named by its database, schema, and name. A namespace name filter applies to
the schema name only, so it selects that schema in every listed database,
and combined with the `database` option it selects one namespace. This holds
until [#104](https://github.com/scalar-labs/scalardb-analytics-connectors/issues/104)
makes the filter match whole namespace sequences.

Snowflake has an `INFORMATION_SCHEMA` per database and none that spans the
account, so the lists read the databases with `SHOW TERSE DATABASES` and
then each database's `INFORMATION_SCHEMA` with one statement; the table
metadata request reads each requested database's tables and columns with one
statement each, and the keys with three `SHOW` commands per schema that
holds a requested base table. A database whose `INFORMATION_SCHEMA` can no
longer be read, because it is gone or the role lost access after it was
listed, is an unreadable range of the lists.

Not listed or read:

- the `SNOWFLAKE` database, Snowflake's own;
- every database's `INFORMATION_SCHEMA` schema;
- temporary tables, which only the session that created them sees.

Shared and imported databases, such as `SNOWFLAKE_SAMPLE_DATA`, are listed.
`INFORMATION_SCHEMA` shows only the objects the role holds a privilege on,
and Snowflake reports an object that does not exist and one the role may not
see alike, error 2003 `does not exist or not authorized`, so a requested
table it does not show is `not found`, never `does not exist`, as is an
excluded one. A table shown to a role without `SELECT` on it is read as
metadata, and reading its rows is `permission denied`. Names are compared
exactly as stored: an identifier created without quotes is stored in upper
case, so `orders` does not name `ORDERS`. Generated SQL quotes every name.

## Type mapping

Data Source types are read from `INFORMATION_SCHEMA.COLUMNS`: `DATA_TYPE`,
in which Snowflake has resolved aliases, so `INT` is `NUMBER` of precision
38 and scale 0, `VARCHAR`, `STRING`, and `CHAR` are `TEXT`, `DOUBLE` and
`REAL` are `FLOAT`, and `DATETIME` is `TIMESTAMP_NTZ`; with
`NUMERIC_PRECISION`, `NUMERIC_SCALE`, `DATETIME_PRECISION`,
`CHARACTER_MAXIMUM_LENGTH`, `CHARACTER_OCTET_LENGTH`, and `COLLATION_NAME`.
Table metadata states the Data Source type as `DATA_TYPE` with those
parameters and the collation, such as `NUMBER(38,0)`,
`TEXT(16777216) COLLATE 'en-ci'`, or `TIMESTAMP_NTZ(9)`. The length of
`TEXT` is `CHARACTER_MAXIMUM_LENGTH`. `BINARY` is measured in bytes, and an
account reported its `CHARACTER_MAXIMUM_LENGTH` as NULL, so its length is
`CHARACTER_MAXIMUM_LENGTH` or else `CHARACTER_OCTET_LENGTH`, and `BINARY`
without a length when neither is reported.

| Data Source type | Analytics type | Snowflake's comparison | Runs remotely |
| --- | --- | --- | --- |
| `NUMBER(p,s)`, including `INT`, `BIGINT`, and the other integer aliases as `NUMBER(38,0)` | `Decimal(p, s)` | The same | Comparisons with a `Decimal` of the same precision and scale |
| `FLOAT` (every alias, 64-bit) | `Double` | The same: NaN equals NaN and is larger than any other value, and -0 equals 0 | Comparisons with a `Double` |
| `TEXT` without a collation, including `CHAR(n)` | `Text` | The same: UTF-8 bytes, and trailing spaces count; `CHAR` values are not padded | Comparisons with `Text`, on `BASE TABLE`s and `EVENT TABLE`s only |
| `TEXT` with a collation | `Text` | Every collation specification folds case or accents, ignores trailing spaces (`rtrim`), or orders by locale | None |
| `BINARY` | `Blob` | The same | None |
| `BOOLEAN` | `Boolean` | The same | Comparisons with a `Boolean` |
| `DATE` | `Date` | The same | Comparisons with a `Date` from 0001-01-01 to 9999-12-31 |
| `TIME(p)` | `Time` for p 0, 3, 6, or 9, and not mapped at other precisions; a value with digits below a microsecond is a `data` error | The same | None |
| `TIMESTAMP_NTZ(p)` | `Timestamp`; as `TIME` | The same | Comparisons with a `Timestamp` in years 1 to 9999 |
| `TIMESTAMP_LTZ(p)` | `TimestampTz` (the instant); as `TIME` | The same: by instant | Comparisons with a `TimestampTz` in years 1 to 9999 |
| `TIMESTAMP_TZ(p)` | `TimestampTz` (the instant; the offset is lost); as `TIME` | The same: by instant | Comparisons with a `TimestampTz` in years 1 to 9999 |

`NUMBER(p,0)` stays a decimal, so integer columns are `Decimal(38, 0)`. Every precision of `TIMESTAMP_*` maps, including the
default, 9: a value whose digits below a microsecond are not zero cannot be
carried exactly and is a `data` error; at precision 7 to 9, a value
outside the years 1677 to 2262 also fails the read, as a `data-source`
error ([Coverage](#coverage)). This is decided:
Analytics times and timestamps hold microseconds, and truncating the digits
below a microsecond would lose data without a trace, while leaving
precisions 7 to 9 unsupported would leave most Snowflake timestamp columns
unreadable. `TIME(p)` at a precision other than 0, 3, 6, or 9 is not mapped.

Not mapped, as decided for this version: the semi-structured `VARIANT`,
`OBJECT`, and `ARRAY`, which the driver returns as pretty-printed JSON text
that is not canonical; structured
`ARRAY(T)`, `OBJECT(...)`, and `MAP(K, V)`, which it also returns as JSON
text; `GEOGRAPHY`, `GEOMETRY`, `VECTOR`, `FILE`, `DECFLOAT`, `UUID`, and the
other types without an Analytics type.

Whether a text column compares as bytes is read from `COLLATION_NAME`: a
table column without one compares its UTF-8 bytes, so its comparisons run
remotely, and any collation specification keeps them local. Text
comparisons on views and materialized views always stay local: a view's
column takes its collation from its query, such as a `COLLATE` expression
or a collated column, which `INFORMATION_SCHEMA` is not known to report. That a NULL
`COLLATION_NAME` means byte comparison, and that a column created under a
`DEFAULT_DDL_COLLATION` shows that collation in `COLLATION_NAME`, are to
verify; the conformance suite filters on columns of each kind.

## Coverage

This version covers every mapping rule in its [type mapping](#type-mapping)
but `TIME(p)` at a precision other than 0, 3, 6, or 9, by converting the
driver's output (`src/driver_output.rs`):

| Mapping rule | Driver output | Conversion |
| --- | --- | --- |
| `NUMBER(p,s)` | `Decimal128(p,s)` | To the narrowest Arrow decimal of precision p, `Decimal32` up to 9 and `Decimal64` up to 18; never to an integer type |
| `TIME(p)` | `Time32` in seconds (p 0) or milliseconds (p 3), `Time64` in microseconds (p 6) or nanoseconds (p 9) | To microseconds; a value with a fraction of a microsecond is a `data` error |
| `TIMESTAMP_NTZ(p)` | `Timestamp` without a time zone, in seconds (p 0), milliseconds (1 to 3), microseconds (4 to 6), or nanoseconds (7 to 9) | To microseconds; a value with a fraction of a microsecond is a `data` error |
| `TIMESTAMP_LTZ(p)` | `Timestamp` of p's unit labelled with the session's time zone, UTC | As `TIMESTAMP_NTZ`, labelled `UTC`; the instant is unchanged |
| `TIMESTAMP_TZ(p)` | `Timestamp` of p's unit labelled `UTC`, each value's instant | As `TIMESTAMP_LTZ` |

`FLOAT` arrives as `Float64`, `TEXT` as `Utf8`, `BINARY` as `Binary`,
`BOOLEAN` as `Bool`, and `DATE` as `Date32`, their Analytics storage types.
These are the types the driver's source builds for each Snowflake type
(`record_reader.go`) and are to verify against an account. A column that
arrives in another form, such as a decimal of another scale, fails the read
as `internal`, naming the type that arrived.

`TIME(p)` at precision 1, 2, 4, 5, 7, or 8 is `unsupported` with the reason
that the mapping is not implemented: the driver reads Snowflake's value,
scaled by 10^p, as the next smaller Arrow time unit, so `TIME(7)` values
would arrive ten times too large.

The values that cannot be carried exactly, and fail the read:

- a time or timestamp whose digits below a microsecond are not zero, a
  `data` error;
- a timestamp of precision 7 to 9 outside 1677-09-21 to 2262-04-11, the
  range of Arrow nanoseconds, which the driver reports instead of
  overflowing. The contract makes it a `data` error, but it is a
  `data-source` error: the driver rejects the value while it converts a
  batch of the result stream, the first batch included, and the Rust ADBC
  driver manager does not yet import an error's status from a result
  stream ([apache/arrow-adbc#4984](https://github.com/apache/arrow-adbc/issues/4984)),
  so only its text reaches the connector. The driver reports it with a
  status only in a result Snowflake sends as JSON, which the connector's
  reads do not request. The [conformance suite](#tests) checks this as a
  known deviation and fails once the connector meets the contract.

## Pushdown

| Offered work | Runs remotely when |
| --- | --- |
| Projection | It selects plain columns, and no filter stays local below it |
| Filter | The whole filter is AND, OR, and NOT of the comparisons the Type mapping section lists and `IS [NOT] NULL`, each between a column and a constant or column of the same type; otherwise the whole filter stays local |

Literals state their type: decimals with their scale; floating-point values
in exponent notation, which Snowflake reads as `FLOAT`, or as the cast of
`'NaN'`, `'inf'`, and `'-inf'`; strings with quotes doubled and backslashes
doubled, since Snowflake reads a backslash as an escape; and dates and
timestamps through `TO_DATE`, `TO_TIMESTAMP_NTZ`, and `TO_TIMESTAMP_TZ` with
an explicit format, `TIMESTAMP_TZ` values with the offset `+00:00`, so
neither the session's input formats nor its time zone changes a comparison.
Binary values, times, `LIKE`, and `LIMIT` stay local.

## Known limitations

An account run found one deviation, the error kind of a timestamp outside
the nanosecond range ([Coverage](#coverage)), which the conformance fixture
states. To verify against an account, each checked by the suite where it
can be:

- the Arrow types the driver returns for each Snowflake type
  ([Coverage](#coverage)), and that it misreads `TIME(p)` at precisions that
  are not a multiple of 3;
- the `INFORMATION_SCHEMA` spellings: the `DATA_TYPE` values, the default
  `CHARACTER_MAXIMUM_LENGTH` of `VARCHAR` (16777216), whether
  `CHARACTER_OCTET_LENGTH` reports the default length of `BINARY`
  (8388608),
  the `TABLE_TYPE` values and `IS_*` flags, and the nullability of view
  columns;
- the output columns of `SHOW PRIMARY KEYS`, `SHOW UNIQUE KEYS`, and
  `SHOW IMPORTED KEYS`, which are read by name, and whether `SHOW IMPORTED
  KEYS` names a referenced table the role cannot see;
- that a text column without a collation compares its UTF-8 bytes, and that
  `DEFAULT_DDL_COLLATION` shows in `COLLATION_NAME`
  ([Type mapping](#type-mapping));
- that Snowflake compares NaN as equal to itself and above every number, and
  -0 as equal to 0, as it documents, and reads a literal in exponent
  notation, such as `1e-1`, as `FLOAT`;
- whether a view column's `COLLATION_NAME` reports the collation of its
  query, which would let text comparisons on views run remotely;
- the error numbers the error table reads, below;
- the cancellation described below, including that dropping the read's
  stream stops its downloads;
- that a read whose connection breaks fails as `connection` and leaves the
  session unusable when the network stays down for longer than the driver's
  retries, described below;
- whether an `INFORMATION_SCHEMA` query of a large database fails with
  `Information schema query returned too much data`: the lists filter by
  schema only when the request names schemas.

Errors are classified by Snowflake's error number, which the driver passes
as the vendor code, and SQLSTATE, and by the text of the driver's own
failures. Every rejected login, whose SQLSTATE is `08004`, is
`authentication`, whatever its number: a wrong password (390100), an invalid
JWT (390144), an expired or invalid token, a locked or disabled user, or a
login that needs multi-factor authentication; except a role not granted to
the user (390189), `permission denied`, and a warehouse that does not exist
or is not authorized (390201), `invalid settings`. An object that does not
exist or is not authorized (2003) is `not found`, insufficient privileges
(3001) `permission denied`, and no active warehouse (606) `invalid
settings`. HTTP 502, 503, or 504 while logging in (gosnowflake's 260007), and
requests the driver stopped retrying after HTTP 429 or 503, are retryable
`resource` errors; after another HTTP status, retryable `data-source`
errors. Any HTTP request that failed without a response, such as one whose
connection broke, is a retryable `connection` error. A syntax error's
message loses its text after `syntax error`, since Snowflake quotes the
statement there. Errors not in the table, such as a warehouse suspended by
a resource monitor or a statement that reached its timeout, fall back to
their SQLSTATE class. Any error the driver reports in the middle of a result
stream reaches the connector as text only, so it is `data-source`.

A dropped table is `not found`, not `does not exist`: Snowflake reports an
object the role may not see the same way.

The driver stops a query at Snowflake only while it waits for the query to
finish: gosnowflake then sends Snowflake an abort request. Snowflake returns
no row before a query ends, so the query has finished before the first batch
is read. Cancelling a read or letting it expire therefore stops the query
while it runs, and afterwards ends the read at its next pull; a cancel that
then finds no query running succeeds. A pull already waiting for a result
download completes that batch first; releasing the read stops the downloads
still in flight. `ABORT_DETACHED_QUERY` stops a query whose client
disappeared.

A connection that breaks does not by itself fail a read: gosnowflake sends
a request whose connection failed again, up to 7 times over at most about
92 seconds, with the same request ID, so Snowflake resumes it and the query
keeps running. A read fails, as a retryable `connection` error that makes
the session unusable, only when the network stays down for longer than
that. An account run whose fixture broke the connections only once found
the read of its ten-minute waiting query ending normally after ten minutes,
so the fixture now keeps the network down for two minutes
([Tests](#tests)); that the read then fails as described is to verify.

The suite's stop cases interrupt a read 0.5 to 1 second after its first
pull begins, whether or not its statement has reached Snowflake by then,
so a passing case does not show that the connector stops a statement
already running at Snowflake. The suite is to interrupt a read only once
the fixture sees its statement running at the source
([#105](https://github.com/scalar-labs/scalardb-analytics-connectors/issues/105)),
which closes this gap; until then the fixture writes to standard error how
many of the run's queries were running when it broke the connections and
when each case first checked that the source was idle. Likewise,
Snowflake returns the long read's first batch only once its query has
ended, so releasing that read finds no query running at Snowflake, and the
suite's check that releasing a stream partway stops the source query passes
without showing that it would.

The library's connection timeout limits logging in, through the driver's
login timeout, but not a server that accepts the connection and never
answers: each request waits up to the driver's client timeout, 15 minutes,
before it fails.

Metadata requests cannot be made to wait at Snowflake: `INFORMATION_SCHEMA`
takes no locks a reader could wait for. The suite's checks that a cancelled
or expired metadata request stops at the source therefore do not run for
this connector; cancellation and timeouts of reads, which use the same
driver cancellation, are checked.

Reading a table is one `SELECT`, which reads the table as of the statement's
start; external tables have no such guarantee. The semi-structured types,
which many Snowflake schemas use, are not mapped.

The account the scheduled suite runs against is on a free tier, so the suite
runs there weekly and by hand only ([Tests](#tests)): a pull request is not
checked against an account, and heavier use could exhaust the quota.

## Compatibility

Only combinations that passed this crate's tests are listed.

| Snowflake | ADBC driver | Platform |
| --- | --- | --- |

No account has been tested.

## Tests

The unit tests need no driver, network, or account: they cover the options,
the type mapping, the `INFORMATION_SCHEMA` statements, the `SHOW ... KEYS`
results, and the conversion of their rows, the rendered SQL and literals,
pushdown, the error table, and the conversion of the driver's output from
hand-built Arrow arrays. `tests/driver.rs` loads the driver from
`ADBC_DRIVER_DIRECTORY`, which the Nix development shell sets. It opens
sessions in a child process whose `HTTPS_PROXY` names a port on `127.0.0.1`
where nothing listens or every connection closes at once, since the driver
has no option for another host, with
`SNOWFLAKE_DISABLE_PLATFORM_DETECTION=true`, checking that the failures are
`connection` errors and reveal no credential; nothing leaves `127.0.0.1`. It
also checks that a private key the driver cannot read is `invalid settings`.
It is skipped when the directory is not set. Neither needs Docker:

```sh
nix develop --command cargo test -p connector-snowflake
```

`tests/conformance` runs the SDK's connector conformance suite against a
Snowflake account; without these variables it is skipped, saying which are
missing:

| Variable | Value |
| --- | --- |
| `SNOWFLAKE_TEST_ACCOUNT` | The account identifier |
| `SNOWFLAKE_TEST_USER` | The login name |
| `SNOWFLAKE_TEST_PASSWORD`, `SNOWFLAKE_TEST_TOKEN`, or `SNOWFLAKE_TEST_PRIVATE_KEY` | Exactly one credential; the key unencrypted PKCS#8 RSA in PEM |
| `SNOWFLAKE_TEST_WAREHOUSE` | Optional; the warehouse the suite runs on, if not the user's default |
| `SNOWFLAKE_TEST_ROLE` | Optional; the role, if not the user's default |
| `SNOWFLAKE_TEST_DATABASE` | Optional; a pre-made database the fixture creates its schemas in |

Without `SNOWFLAKE_TEST_WAREHOUSE`, the user needs a default warehouse;
otherwise every query fails with no active warehouse (606). The role needs
`USAGE` on the warehouse. The fixture creates two schemas with a unique
suffix and loads its tables through the same driver. With
`SNOWFLAKE_TEST_DATABASE`, it creates them in that database, on which the
role needs `USAGE` and `CREATE SCHEMA`, and drops both schemas when the
test ends. Without it, it creates a database named `CONFORMANCE_` and a
unique suffix, which needs `CREATE DATABASE` on the account, and drops the
database when the test ends. Either way it drops them also when the test
fails. A run resumes the warehouse and runs queries that take minutes until
the suite cancels them, so it costs credits.

The workflow `.github/workflows/snowflake-account.yml` runs the suite
against the Snowflake account that the ScalarDB Analytics enterprise
repository's CI uses, every Monday at 06:00 UTC and when started by hand,
never for a pull request or push. It logs in with a password, reading the
account and user from the repository variables
`SCALAR_DB_ANALYTICS_CI_SNOWFLAKE_ACCOUNT` and
`SCALAR_DB_ANALYTICS_CI_SNOWFLAKE_USERNAME` and the password from the
repository secret `SCALAR_DB_ANALYTICS_CI_SNOWFLAKE_PASSWORD`, the same names
as in that repository, with the user's default warehouse and role and a
database of its own; when one of them is missing, it skips the run with a
notice and succeeds.
The account is on a free tier, whose quota frequent runs would exceed, so
the suite runs no more often than that.

The fixture observes whether a query still runs through
`INFORMATION_SCHEMA.QUERY_HISTORY_BY_USER`, filtered by the run's schema
name. Its waiting read is a view that counts what `GENERATOR` produces for
ten minutes, and its long read a view of fifty million generated rows,
whose first batch arrives only once the query has finished. It breaks
connections with a local HTTPS CONNECT proxy that `HTTPS_PROXY` names:
gosnowflake checks Snowflake's certificate against its host name, so a
proxy cannot stand in for the host. The proxy then closes every new
connection for two minutes, longer than gosnowflake's retries of a failed
request take, and the fixture waits for that to end before it drops its
objects. The suite reports nothing per stop case, so the fixture writes
each stop case it starts to standard error. The Go runtime reads the environment
when the driver loads, so the test runs the suite in a child process with
`HTTPS_PROXY` and `SNOWFLAKE_DISABLE_PLATFORM_DETECTION` set. One credential
cannot show permission denied, so that error is not covered.
