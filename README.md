# Prokrust PostgreSQL connector

Read one PostgreSQL 14+ table into typed Parquet with aligned row lineage. The
provider supports discovery, column projection and read-only snapshots. The
controller and runtime ship in one image. Install the
[CRD and controller charts](charts/connector-postgres/README.md) before
creating a `sources.prokrust.ai/v1beta1` `PostgresConnection`.

## Connect

Use a dedicated login with `CONNECT` on the database, `USAGE` on the selected
schemas, `SELECT` on allowed tables and permission to export snapshots. Keep
the role free of write privileges. Use a single database server that accepts
snapshot export and import. Avoid endpoints that distribute connections across
different replicas. Configure TLS with a certificate for the database hostname.

Create a workspace Secret with exact `host`, `port`, `database` and `role` keys
matching the [connection](examples/retail.json). For a private certificate
authority, add a PEM `ca.crt` bundle. It replaces system trust roots. Choose
one authentication method.

| `authMode` | Additional Secret keys | Server configuration |
| --- | --- | --- |
| `clientCertificate` | `tls.crt` PEM chain and unencrypted PEM `tls.key` | [Certificate authentication](https://www.postgresql.org/docs/current/auth-cert.html) for the login |
| `password` | `password` | Prefer SCRAM-SHA-256 |

Keep secrets out of manifests. Restrict access to source Secrets and creation
of connections. Use a separate Secret for each approved destination and
principal. Rotate all fields together. Each new session reads one projected
Secret generation. The connector requires TLS with hostname verification.
Passwordless certificate authentication still requires protecting a private key.

Edit the example to match the workspace and create the connection. For the
example, a table can select `retail.invoices` using
[this selector](examples/invoices-selector.json).

```sh
kubectl -n analytics apply -f examples/retail.json
kubectl -n analytics get postgresconnection retail-postgres -o yaml
```

## Read contract

* Configure up to 32 explicit non-system schemas. Browse a schema with
  `{"kind":"schema","schema":"retail"}`. Only table selectors can be scanned.
  Schema, table and field names use case-sensitive ASCII identifiers of at
  most 63 bytes. The first character must be a letter or underscore. Later
  characters may also be digits. The runtime quotes each identifier.
* Use ordinary permanent tables without inheritance, partitioning or row-level
  security. Views, foreign tables, arbitrary SQL, CDC and writes are excluded.
  Select up to 128 fields. Unsupported columns can be excluded by projection.
* Supported types include boolean, smallint, integer, bigint, real, double
  precision, text, varchar, UUID as text, bytea, date, timestamp and
  timestamptz with microsecond precision, and fixed numeric with precision
  up to 38 and scale between zero and the precision. Preserve local versus UTC
  timestamps. Infinite dates or timestamps and non-finite numeric values fail
  the scan. Variable-width fields together may occupy at most 1 MiB per row.
* Planning opens a read-only repeatable-read transaction, takes an access-share
  lock and [exports its snapshot](https://www.postgresql.org/docs/current/functions-admin.html#FUNCTIONS-SNAPSHOT-SYNCHRONIZATION).
  The lock allows ordinary writes and can delay DDL. Each runtime holds at most
  16 exports. Release on the owning runtime closes the export. If cleanup
  reaches a different replica, the export expires locally after five minutes.
  A 310-second idle-transaction timeout also bounds server resource retention.
* A single partition imports the pinned snapshot and streams the result ordered
  by physical tuple location. Row numbers are stable within that snapshot.
  Each retry imports the same snapshot. Replan after expiration, exporter
  failure or a server change. Each table has its own snapshot.
* Source usage counts connection attempts, SQL requests, delivered PostgreSQL
  DataRow payload bytes and table rows. These counters exclude network framing,
  TLS traffic and internal database I/O. The SDK meters staged bytes. Allow
  at least seven planning requests and eight staging requests, plus retry
  headroom. Statement and lock waits are limited to 120 and 5 seconds,
  respectively. SDK attempt deadlines still apply.

## Development

Run `sh scripts/check.sh` for formatting, Clippy, unit tests, chart validation,
the CRD reference and SDK admission policies. Run `sh scripts/check-postgres.sh`
with Docker and OpenSSL for a disposable PostgreSQL 17 TLS server. It checks
password and certificate logins, access restrictions, discovery, concurrent
writes, cross-session replay, expiry, empty sources, row limits and Parquet
lineage.

For a full round trip, install the Python DuckDB package and set
`PROKRUST_RETAIL_FIXTURE` to a local checkout of
[UCI Retail v1](https://github.com/prokrust-ai/datasets/tree/e78434217f72860a6c3c2ba698de0693d5b42c9a/uci-retail/v1).
The script verifies all four input digests, imports the tables and compares the
connector's Parquet output with the inputs. No real database credentials are
needed. The test removes its container and local keys on exit.

Licensed under Apache-2.0.
