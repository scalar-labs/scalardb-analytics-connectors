# Salesforce

The Salesforce connector reads the objects of a Salesforce org through the
Salesforce REST API, signing in with OAuth 2.0. It lists objects and their
fields from Salesforce's describe results, reads records with one SOQL[^soql]
query per read, and runs filters in that query when Salesforce evaluates them
with the same meaning.

[^soql]: SOQL is Salesforce's query language. The connector runs it through
    the REST API's Query resource.

::: warning Text, Id, and reference comparisons read every record
A comparison on a text, Id, or reference field never runs at Salesforce,
because Salesforce compares those fields differently ([Types](#types)); only
`IS NULL` and `IS NOT NULL` on them do. A lookup by Id or by name, such as `Id = '...'` or `LastName = 'Smith'`, therefore reads
every record of the object and filters them in the query engine. Each page of
the result is a separate REST API request, so a large object takes many
requests. Combine such a filter with `AND` and a date, datetime, number, or
Boolean condition to have Salesforce select fewer records.
:::

## Before you start

| For | You need |
| --- | --- |
| Either flow | A connected app in the org, with OAuth 2.0, and its consumer key |
| `refresh_token` flow | A refresh token issued to the connected app, and its consumer secret when the app requires it for the refresh token flow |
| `jwt_bearer` flow | A certificate held by the connected app, the PEM-encoded RSA private key of that certificate, and the username the connection acts as |

Set up the connected app's OAuth 2.0, such as its scopes and how a refresh
token is obtained, as Salesforce's documentation describes.

## Connecting

The ATTACH name is `salesforce`. `auth_flow` selects the OAuth 2.0 flow, and
each flow takes its own options.

| Option | Type | Required | Secret | Default | Meaning |
| --- | --- | --- | --- | --- | --- |
| `login_url` | String | No | No | `https://login.salesforce.com` | Where access tokens are requested: `https://login.salesforce.com`, `https://test.salesforce.com` for a sandbox, or the org's My Domain URL |
| `auth_flow` | String | Yes | No | — | The OAuth 2.0 flow: `refresh_token` or `jwt_bearer` |
| `client_id` | String | Yes | No | — | The consumer key of the connected app |
| `client_secret` | String | No | Yes | — | `refresh_token` flow: the consumer secret, when the connected app requires it for the refresh token flow |
| `refresh_token` | String | `refresh_token` flow | Yes | — | The refresh token issued to the connected app |
| `username` | String | `jwt_bearer` flow | No | — | The Salesforce username the connection acts as |
| `private_key` | String | `jwt_bearer` flow | Yes | — | The PEM-encoded RSA private key whose certificate the connected app holds, in PKCS #8 or PKCS #1: the PEM text, including its line breaks |
| `jwt_audience` | String | No | No | `login_url` | `jwt_bearer` flow: the `aud` claim of the JWT bearer assertion |

An option of the other flow fails with `invalid settings`.

```sql
ATTACH 'salesforce' AS sf (TYPE scalardb_analytics_connectors,
    auth_flow 'refresh_token', client_id '...', client_secret '...', refresh_token '...');
SELECT Id, LastName FROM sf.sobjects.Contact
WHERE CreatedDate >= TIMESTAMPTZ '2026-01-01 00:00:00+00';
```

The filter on the datetime field `CreatedDate` runs at Salesforce
([Pushdown](#pushdown)).

::: tip Writing the line breaks of `private_key`
- In an ATTACH or `CREATE SECRET` string literal, write the PEM text with its
  line breaks as they are. A SQL string literal can span lines, and `\n`
  inside it is two characters, not a line break.
- In a [definitions file](../guide/duckdb.md#attach-from-a-definitions-file),
  write each line break as `\n`, because a JSON string cannot contain one.
:::

Every object is in the one schema `sobjects`, because Salesforce objects have
no hierarchy. Tables are named by the object's API name.

::: tip Keep credentials out of statements
A DuckDB secret can hold the connection options instead of the ATTACH
statement ([Using with DuckDB](../guide/duckdb.md)).
:::

Attaching obtains an access token, bounded by the connection timeout, so
rejected credentials fail at ATTACH. The sessions of an attached org share
its token, which the connector renews once when Salesforce rejects it.

The connector uses REST API version 62.0. The API version decides how
describe reports fields, so it is fixed rather than a connection option.

::: info A read is a sequence of pages
A read sends one SOQL query and follows its result pages. Whether later pages
reflect changes made after the first page was returned is not confirmed, so
the connector does not claim that a read sees one point-in-time state of the
object.
:::

::: details How Salesforce errors are reported
A retryable error is one where sending the same request again, unchanged,
may succeed. Before reporting an error, the connector itself sends a request
again up to 3 times, waiting longer each time, when the connection could not
be made, timed out, or broke while the response was read, or when Salesforce
answered HTTP 502 or 503. The DuckDB
extension does not retry a failed query.

| Salesforce error | Reported as |
| --- | --- |
| The token endpoint refuses the grant | `authentication` |
| `INVALID_SESSION_ID` after the token was renewed once | `authentication` |
| `INSUFFICIENT_ACCESS`, `INSUFFICIENT_ACCESS_OR_READONLY` | `permission denied` |
| `INVALID_TYPE`, `INVALID_FIELD`: the object or field is hidden or deleted | `not found` |
| `REQUEST_LIMIT_EXCEEDED`, HTTP 429 | `resource`, retryable |
| `MALFORMED_QUERY`, `INVALID_QUERY_FILTER_OPERATOR` | `internal` |
| `QUERY_TIMEOUT`, `INVALID_QUERY_LOCATOR`, HTTP 5xx | `data-source`, retryable |
| A connection that cannot be made or breaks | `connection`, retryable |
:::

## Requirements

Nothing to install: the HTTP client, TLS, and root certificates are built
into the library. The connector is in the packages of every platform.

## Types

The source type of a field is the `type` describe reports for it, followed by
`(precision,scale)` for `double`, `currency`, and `percent`, such as
`double(18,2)`.

SOQL compares only a field with a literal, so a comparison evaluated at the
source is always between a filterable field and a literal of the column's
type. A dash means the query engine evaluates it after the read.

| Salesforce type | Analytics type | Evaluated at the source |
| --- | --- | --- |
| `id`, `reference` | `Text` | — |
| `string`, `textarea`, `picklist`, `combobox`, `email`, `phone`, `url`, `encryptedstring` | `Text` | — |
| `multipicklist` | `Text`: the selected values joined by `;` | — |
| `boolean` | `Boolean` | Equality and inequality |
| `int` | `Int` | Equality and ordering |
| `long` | `BigInt` | Equality and ordering |
| `double(p,s)`, `percent(p,s)` | `Decimal(p, s)` when p is 1 to 38 | Equality and ordering |
| `currency(p,s)` | `Decimal(p, s)` when p is 1 to 38 | — |
| `date` | `Date` | Equality and ordering, with a literal from 1700-01-01 to 4000-12-31 |
| `datetime` | `TimestampTz` | Equality and ordering, with a literal in whole seconds from 1700-01-01 to 4000-12-31[^seconds] |
| `time` | `Time` | — |

[^seconds]: A SOQL date-time literal has no fraction of a second.

::: details How Salesforce compares differently from the Analytics types
A comparison that Salesforce evaluates with a different meaning runs in the
query engine instead.

| Salesforce type | Salesforce's comparison |
| --- | --- |
| `id`, `reference` | Equates the 15- and 18-character forms of an ID |
| `string` and the other text types | Equality ignores case; ordering follows the user's locale |
| `multipicklist` | Equality compares the set of selected values |
| `boolean` | The same equality; SOQL does not order Booleans |
| `currency(p,s)` | In a multi-currency org, compares after converting to the corporate currency |
| Every other type | The same |

`time` comparisons agree with the Analytics comparison but are not yet
evaluated at Salesforce, so they run in the query engine.

This is the connector's understanding of Salesforce's behavior. Tests against
a real org checked text and email equality ignoring case, a literal keeping
its trailing spaces, an ID equal to its 15-character form, `!=` true and
ordering false for null, and the comparisons of `boolean`, `int`, `double`,
`percent`, `date`, and `datetime` that run at the source. Text ordering by
locale, `multipicklist` set equality, multi-currency conversion, and the
comparisons of `long` and `time` are not checked against a real org.
:::

A real org stores text without trailing spaces and email addresses in lower
case. An `encryptedstring` field cannot be filtered on, and it reads masked,
one `*` per character, unless the user has the View Encrypted Data
permission.

### Not mapped

- `base64`: a query returns the URL of the content rather than the content;
- `address` and `location`: compounds of fields that describe also lists one
  by one;
- `anyType`: its values change type from row to row;
- `complexvalue`, and every type the table above does not list;
- `double`, `percent`, and `currency` above 38 digits, which are unsupported
  with the reason "mapping not implemented", and above 76 digits, with the
  reason "parameter out of range".

::: warning Left out of `SELECT *` without notice
In DuckDB, a field of these types is silently left out of `SELECT *`, and
naming it fails with the reason. To find such fields, see
[Finding columns that were left out](../guide/duckdb.md#finding-columns-that-were-left-out).
:::

### Values that are errors

Salesforce number fields have at most 18 digits of precision, but Salesforce
holds their values as doubles. It refuses `9999999999999999.99` in a
`double(18,2)` field and stores `99999999999999.99` as `99999999999999.98`.
The connector reads the stored value exactly as Salesforce returns it.

A value with more digits than its field's precision or scale, which a formula
field could return, cannot be carried exactly, and a read that returns one
fails with a `data` error.

A `datetime` field holds instants from 1700-01-01T00:00:00Z to
4000-12-31T00:00:00Z.

::: warning Whether such a query fails can depend on where its filter runs
A read fails only when it returns one of these values. A filter that runs at
Salesforce can exclude the row before it is returned, so the query succeeds. When
the filter stays in the query engine, the row is read first, so the same query
fails. See [Pushdown](#pushdown) for which filters run at Salesforce.
:::

## Source metadata

For each object, the connector returns the parts of its describe result that
state what the object and its fields mean
([Source metadata](../guide/source-metadata.md)).

| What you get | Where it comes from |
| --- | --- |
| The object's API name, label, and whether it is custom | describe |
| Each field's name, label, type, SOAP type, length, precision, scale, and digits | describe `fields` |
| Whether each field is nillable, custom, calculated, case-sensitive, filterable, unique, or an external ID | describe `fields` |
| The objects a reference field points to, its relationship name, and the compound field it belongs to | describe `fields`: `referenceTo`, `relationshipName`, `compoundFieldName` |

Fields are in describe order, which is the column order. Picklist values,
child relationships, record types, and URLs are not read.

The [table metadata](../guide/glossary.md#table-metadata) derives from the
source metadata:

- A column is nullable when its field is `nillable`.
- `Id` is the primary key, and a `unique` field is a unique constraint.
  Salesforce does not name constraints, so each takes its field's name.
- A reference field that points to one object is a foreign key to that
  object's `Id`. A polymorphic reference, which can point to several objects,
  is not a foreign key; its targets stay in the source metadata.
- Objects and fields have no
  [source identifiers](../guide/glossary.md#source-identifier), because
  describe returns no durable ID for them. Comparing two reads of an object
  therefore matches its fields by name.

For example, a `Contact` with `Id`, `LastName`, `Email` (unique), `AccountId`
(a reference to `Account`), and `WhoId` (a reference to `Contact` or `Lead`)
has the primary key `Id`, the unique constraint `Email`, and the foreign key
`AccountId` to `sobjects.Account(Id)`. Its source metadata lists both
reference targets of `WhoId`.

::: details What a user without full access sees
- Field-level security removes fields from describe without saying so. The
  connector cannot rule out hidden columns, so the table metadata of every
  object is marked incomplete. In DuckDB, incomplete table metadata has no visible effect: the extension treats the table like any other.
- describeGlobal and describe hide the objects the user may not see, and a
  hidden object cannot be told from one that does not exist. A name in
  `sobjects` that describe does not find is "not found"; one that describe
  refuses with `INSUFFICIENT_ACCESS` is "permission denied".
- Object names are unique without regard to case, and Salesforce resolves
  them so. `contact`, which describes as `Contact`, "does not exist", and so
  does an object that cannot be queried and a reference outside `sobjects`.
- Table lists hold the objects describeGlobal returns that are queryable and
  not deprecated, ordered by name.
:::

::: info The document's shape can change between connector versions
Source metadata stored before such a change cannot be compared with newly
read source metadata.
:::

## Pushdown

| Work | Runs at Salesforce when |
| --- | --- |
| Filter | Each conjunct, one of the conditions the filter's top-level `AND` joins, moves on its own when it combines comparisons and null tests with `AND` and `OR` only, every comparison is evaluated at the source by the [type mapping](#types), and every field is filterable. The other conjuncts stay in the query engine. |
| Column selection | It selects at least one plain field, and no filter stays in the query engine below it. A field selected twice is read once and repeated in the output. |

`NOT` stays in the query engine: SOQL comparisons are false rather than NULL
for a null field, which agrees under `AND` and `OR` but not under `NOT`.
`!=` is sent as `(field != value AND field != null)`, because SOQL's `!=` is
true for a null field.

Work that does not run at Salesforce runs in the query engine, and the query
returns the same rows ([Pushdown](../guide/pushdown.md)). Whether it fails can
depend on where its filter runs; see
[Values that are errors](#values-that-are-errors).

## Known limitations

A deleted object or field cannot be told from one hidden from the user, so
reading after either is deleted fails with `not found`.

These behaviors were not verified against a real org. The connector's
handling of them is checked only against a mock org that models Salesforce:

- Text ordering by the user's locale, `multipicklist` set equality, and
  currency conversion in a multi-currency org, which keep those comparisons
  in the query engine;
- the comparisons of `long` and `time` fields, and the values of `long`
  fields;
- `REQUEST_LIMIT_EXCEEDED`, `QUERY_TIMEOUT`, an expired query locator, a
  renewed access token, and describe refused with `INSUFFICIENT_ACCESS`.

## Tested versions

| How it was tested | REST API version | Platform |
| --- | --- | --- |
| By the connector's test suite, against a mock org that models Salesforce | 62.0 | macOS arm64, Linux arm64 |
| By the connector's tests against a real org: a sandbox of an Enterprise Edition org, Winter '27, with the `refresh_token` flow | 62.0 | macOS arm64, Linux arm64 |
| By the same tests and sandbox, with the `jwt_bearer` flow | 62.0 | macOS arm64 |

The full developer reference is the connector's
[README](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/crates/connectors/salesforce/README.md).
