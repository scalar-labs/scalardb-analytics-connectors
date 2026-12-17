# DynamoDB

The DynamoDB connector reads the tables of Amazon DynamoDB through the AWS
SDK for Rust. It lists tables with `ListTables`, reads each table's keys from
`DescribeTable`, and reads items with one `Scan` per read, or one `Query`
when the read filters by the partition key. DynamoDB declares the types of
key attributes only, so a table's columns are its key attributes and one
`item` column that holds each whole item as DynamoDB JSON.

::: warning Only a partition key lookup narrows the read
A filter runs at DynamoDB only as the key condition of a `Query`, which needs
the partition key's equality with a constant ([Pushdown](#pushdown)). Any
other filter, such as one on the sort key alone or on an attribute inside
`item`, reads every item of the table with a `Scan` and filters them in the
query engine. A read consumes read capacity by the size of the items it
reads, so a large table takes much capacity. Add `AND` and the partition
key's equality, such as `pk = 'customer#1'`, to have DynamoDB read one
partition only.
:::

## Connecting

The ATTACH name is `dynamodb`.

| Option | Type | Required | Secret | Default | Meaning |
| --- | --- | --- | --- | --- | --- |
| `region` | String | Yes | No | — | The AWS Region of the tables, such as `us-east-1`. Requests are signed for it even when `endpoint` is given. |
| `endpoint` | String | No | No | — | The HTTP(S) URL requests are sent to instead of the Region's DynamoDB endpoint, such as a VPC endpoint or DynamoDB Local |
| `access_key_id` | String | No | No | — | The access key ID of static credentials, with `secret_access_key`. When omitted, the AWS default credential chain supplies credentials. |
| `secret_access_key` | String | No | Yes | — | The secret access key of static credentials, with `access_key_id` |
| `session_token` | String | No | Yes | — | The session token of temporary static credentials, with `access_key_id` and `secret_access_key` |

```sql
ATTACH 'dynamodb' AS ddb (TYPE scalardb_analytics_connectors, region 'us-east-1');
SELECT pk, sk, item FROM ddb.default.orders WHERE pk = 'customer#1';
```

The filter on the partition key `pk` runs at DynamoDB as a `Query`
([Pushdown](#pushdown)).

Every table is in the one schema `default`, because DynamoDB has no level
between an account's Region and its tables. Tables are named by the table
name, so a table keeps its name when `region` or `endpoint` changes.

`region` must be a Region name of letters, digits, and `-` that neither
starts nor ends with `-`, and `endpoint` an HTTP(S) URL with a host. Without
`endpoint`, requests go to the Region's DynamoDB endpoint: an endpoint URL
set by the environment (`AWS_ENDPOINT_URL`, `AWS_ENDPOINT_URL_DYNAMODB`) or
by a shared config profile is not followed, so the options alone name the
Data Source.

### Credentials

`access_key_id` and `secret_access_key` give static credentials, with
`session_token` for temporary ones. Giving only some of them fails with
`invalid settings`. Without them, the AWS default credential chain supplies
credentials from environment variables, the shared config and credentials
files, web identity tokens, and the ECS and EC2 instance metadata endpoints.

::: warning SSO profiles and `credential_process` are not supported
The connector does not build the SDK features that read them, and
`credential_process` would start a process.
:::

::: tip Keep credentials out of statements
A DuckDB secret can hold the connection options instead of the ATTACH
statement ([Using with DuckDB](../guide/duckdb.md)).
:::

Attaching resolves credentials and sends one `ListTables` request for at
most one table, bounded by the connection timeout, so missing or rejected
credentials and an unreachable endpoint fail at ATTACH. Credentials that may
not list tables still attach, since they may read the tables they are
granted.

::: info A read is a sequence of pages
A read is one `Scan` of the table, or one `Query` of one partition, that
follows DynamoDB's result pages. Reads are eventually consistent, which
consumes half the read capacity of strongly consistent reads. Neither a
`Scan` nor a `Query` sees one point-in-time state of the table, so the
connector does not claim that a read does. Cancelling a read, or its timeout,
drops the request in flight; a page DynamoDB has already started reading
still consumes its capacity.
:::

::: details How DynamoDB errors are reported
A retryable error is one where sending the same request again, unchanged,
may succeed. The SDK makes up to three attempts of a request that is
throttled, fails with a server error, or cannot reach DynamoDB, backing off
between attempts. The connection timeout bounds establishing each
connection, and the wait for each response is bounded at five minutes; a
request that exceeds either is a retryable `connection` error. The DuckDB
extension does not retry a failed query.

| DynamoDB error | Reported as |
| --- | --- |
| `UnrecognizedClientException`, `InvalidSignatureException`, `ExpiredTokenException`, or no credentials from the credential chain | `authentication` |
| `AccessDeniedException` | `permission denied` |
| `ResourceNotFoundException` | `does not exist` |
| `ValidationException`: the connector built an invalid request | `internal` |
| `ProvisionedThroughputExceededException`, `ThrottlingException`, `RequestLimitExceeded` | `resource`, retryable |
| `InternalServerError`, another HTTP 5xx | `data-source`, retryable |
| A connection that cannot be made, times out, or breaks | `connection`, retryable |

DynamoDB's message is returned for each error except `ValidationException`,
whose message can quote the request's expressions.
:::

## Requirements

Nothing to install: the AWS SDK for Rust, the HTTP client, and TLS are built
into the library. Root certificates come from the operating system's trust
store, so corporate certificate authorities and VPC endpoints need no extra
setting. The connector is in the packages of every platform.

## Types

The source type of a key attribute is its `AttributeType` in the
`AttributeDefinitions` of `DescribeTable`: `S`, `N`, or `B`. The `item`
column's source type is the connector's own spelling, `item`.

The last column lists the comparisons that DynamoDB evaluates; a dash means
the query engine evaluates them after the read. A comparison evaluated at
the source is always between a key column and a constant of its type.

| DynamoDB type | Analytics type | Evaluated at the source |
| --- | --- | --- |
| `S` | `Text` | In a key condition only: the partition key's equality, and the sort key's equality and ordering ([Pushdown](#pushdown)) |
| `B` | `Blob` | In a key condition only: the partition key's equality, and the sort key's equality and ordering ([Pushdown](#pushdown)) |
| `item` | `Json` | — |

::: details How DynamoDB compares differently from the Analytics types
| DynamoDB type | DynamoDB's comparison |
| --- | --- |
| `S` | The same: by the bytes of the UTF-8 encoding |
| `B` | The same: by unsigned bytes |
| `item` | None: DynamoDB does not compare whole items |

A key is never NULL, so a `Query`'s key condition evaluates `S` and `B`
comparisons with the meaning of the Analytics comparison.
:::

### The `item` column

`item` holds the whole item, key attributes included, as DynamoDB JSON: each
attribute value is an object with one member named by its type descriptor,
as DynamoDB's API writes it, such as
`{"price":{"N":"1.50"},"tags":{"SS":["a"]}}`.

- A number keeps its exact decimal text, a set stays apart from a list, and
  binary is base64 under `B` or in `BS`.
- The members of the item and of every map are in the byte order of their
  names, and the elements of every set in the byte order of their text or
  bytes, since DynamoDB keeps no order of either. Equal items therefore have
  equal text. List elements keep their order.

Attributes other than keys have no typed columns; their values are read
through `item`.

### Not mapped

- `N`: a number holds up to 38 significant digits with an exponent from -130
  to +125, and no Analytics `Decimal(p, s)` holds every such value. A table
  keyed by a number lists that key as an unsupported column, and its values
  stay readable in `item`.

::: warning Left out of `SELECT *` without notice
In DuckDB, a key column of type `N` is silently left out of `SELECT *`, and
naming it fails with the reason. To find such columns, see
[Finding columns that were left out](../guide/duckdb.md#finding-columns-that-were-left-out).
:::

### Values that are errors

These values cannot be carried exactly, and a read that returns one fails
with a `data` error:

- an attribute value of a type the AWS SDK does not know;
- a key attribute whose value is of another type than its definition, which
  DynamoDB does not store.

::: warning Whether such a query fails can depend on where its filter runs
A read fails only when it returns one of these values. A filter that runs at
DynamoDB as a key condition reads only the items it selects, so the query
succeeds when it excludes the item. When the filter stays in the query
engine, the item is read first, so the same query fails. See
[Pushdown](#pushdown) for which filters run at DynamoDB.
:::

## Source metadata

For each table, the connector returns the parts of its `DescribeTable`
result that define the table
([Source metadata](../guide/source-metadata.md)).

| What you get | Where it comes from |
| --- | --- |
| The table's name, ID, and ARN | `TableName`, `TableId`, `TableArn` |
| The table's key schema: partition key, then sort key | `KeySchema` |
| The declared types of the attributes that key the table or its indexes | `AttributeDefinitions` |
| Global and local secondary indexes, with their names, key schemas, and projections | `GlobalSecondaryIndexes`, `LocalSecondaryIndexes` |
| Billing mode | `BillingModeSummary` |
| Table class | `TableClassSummary` |
| Stream settings | `StreamSpecification` |

Item counts, sizes, table and index statuses, creation time, and provisioned
or on-demand throughput are not read. They change without any change to the
table's definition, and DynamoDB refreshes item counts only about every six
hours, so reading them would make two reads of an unchanged table differ.

The [table metadata](../guide/glossary.md#table-metadata) derives from the
source metadata:

- The columns are the partition key, then the sort key, typed from the
  attribute definitions, then `item`. They are NOT NULL, since every item has
  its key attributes.
- The primary key is the key columns, named after the table, since DynamoDB
  does not name it. Secondary indexes do not keep their keys unique, so they
  are not constraints; they stay in the source metadata.
- The table's [source identifier](../guide/glossary.md#source-identifier) is
  its `table_id`, which a re-created table does not share; the ARN stays the
  same across re-creation. Columns have no source identifier.
- `DescribeTable` hides no key attribute, so the table metadata is complete.

For example, a table `orders` keyed by `pk` (`S`) and `sk` (`B`), with a
global secondary index keyed by `customer`, has the columns `pk` (`Text`),
`sk` (`Blob`), and `item` (`Json`), and the primary key `orders (pk, sk)`. Its
source metadata lists the index and the attribute definition of `customer`.

::: details What credentials without full permissions see
- IAM checks a request before DynamoDB looks up its table, so a table that
  `DescribeTable` refuses with `AccessDeniedException` may or may not exist,
  and is "not found".
- `ResourceNotFoundException`, which DynamoDB returns only to credentials
  that may describe the table, is "does not exist". So is a table outside
  `default`, or a name that cannot name a table.
- Table lists hold every table `ListTables` returns. When the credentials may
  not list tables, the schema `default` cannot be read.
:::

::: details Full example: a table and its source metadata
This is the source metadata of the `orders` table above, with a global
secondary index `by_customer` that copies the attribute `total`, on-demand
billing, and a stream. It comes from the connector's tests, read from a mock
endpoint that answers as DynamoDB does, not from DynamoDB; the IDs are the
mock's.

```json
{
  "name": "orders",
  "table_id": "4b2c6f0e-0b7a-4d4e-9d7c-1f2a3b4c5d6e",
  "arn": "arn:aws:dynamodb:us-east-1:123456789012:table/orders",
  "key_schema": [
    { "attribute_name": "sk", "key_type": "RANGE" },
    { "attribute_name": "pk", "key_type": "HASH" }
  ],
  "attribute_definitions": [
    { "attribute_name": "pk", "attribute_type": "S" },
    { "attribute_name": "sk", "attribute_type": "B" },
    { "attribute_name": "customer", "attribute_type": "S" }
  ],
  "global_secondary_indexes": [
    {
      "name": "by_customer",
      "key_schema": [{ "attribute_name": "customer", "key_type": "HASH" }],
      "projection": { "projection_type": "INCLUDE", "non_key_attributes": ["total"] }
    }
  ],
  "local_secondary_indexes": [],
  "billing_mode": "PAY_PER_REQUEST",
  "table_class": null,
  "stream": { "enabled": true, "view_type": "NEW_IMAGE" }
}
```

The key schema keeps the order `DescribeTable` returns; the columns still
start with the partition key.
:::

::: info The document's shape can change between connector versions
A stored document is compared only with one from the same connector version.
:::

## Pushdown

| Work | Runs at DynamoDB when |
| --- | --- |
| Filter | Among the conditions the filter's top-level `AND` joins is the partition key's equality with a constant. That condition, and the first comparison (`=`, `<`, `<=`, `>`, or `>=`) of the sort key with a constant, become the key condition of a `Query`, which reads one partition. Every other condition stays in the query engine. A constant that is empty or longer than DynamoDB allows for the key, 2048 bytes for a partition key and 1024 for a sort key, does not qualify. |
| Column selection | It selects at least one plain column, and no filter stays in the query engine below it. A selection of key columns only reads those attributes, so whole items are not returned; one that selects `item` reads whole items. A column selected twice is read once and repeated in the output. |

No other filter runs at DynamoDB: a DynamoDB filter expression is applied
after items are read, so it saves no read capacity, and it is false rather
than NULL for a missing attribute. Without the partition key's equality, the
read is a `Scan` of the whole table.

A column selection reduces the data DynamoDB returns but not the read
capacity a read consumes, which follows the size of the items read.

Work that does not run at DynamoDB runs in the query engine, and the query
returns the same rows ([Pushdown](../guide/pushdown.md)). Whether it fails can
depend on where its filter runs; see
[Values that are errors](#values-that-are-errors).

## Known limitations

- A table whose partition or sort key attribute is named `item` has no column
  holding the whole item, since its key column has that name; only its key
  attributes can be read.

## Tested versions

| How it was tested | DynamoDB | AWS SDK for Rust | Platform |
| --- | --- | --- | --- |
| By the connector's test suite, against a mock endpoint that answers with DynamoDB responses, including IAM denials, rejected credentials, and throttling | — | `aws-sdk-dynamodb` 1.140.0, `aws-config` 1.13.3 | macOS arm64, Linux x86_64 |
| By the connector's conformance tests, against a DynamoDB Local container | DynamoDB Local 3.3.2 | `aws-sdk-dynamodb` 1.140.0, `aws-config` 1.13.3 | Linux x86_64 |

DynamoDB itself has not been tested.

The full developer reference is the connector's
[README](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/crates/connectors/dynamodb/README.md).
