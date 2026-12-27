# Frequently asked questions

## What is this plugin?

It is a Trino driver plugin for Tabularis. It lets you browse catalogs and schemas, inspect tables and views, and run SQL from the Tabularis editor and notebooks.

## Which Tabularis version do I need?

Tabularis v0.26.0 or later is required for query cancellation support. See the [README](README.md) for the current requirement.

## How do I install it?

Install it from the Tabularium registry through Settings, then Plugins, in Tabularis, or follow the manual installation steps in the README. Manual installation means downloading the archive for your operating system and architecture, then copying the plugin executable and the `.tabularium` manifest into the Trino plugin directory.

## Can I edit data with this plugin?

No. The plugin is read-only. Grid editing, CRUD, DDL actions and Visual EXPLAIN are not supported.

## How do I configure a connection?

Use the connection configuration table in the README. In short: Host is the Trino coordinator hostname or URL, Database name is the default catalog, and Trino-specific options are appended to the Host field as a query string. The connection-string field is not used.

## Which authentication methods are supported?

Unauthenticated local development, HTTP Basic authentication, JWT or OAuth2 access tokens, external OAuth2 browser login, and mutual TLS are covered in the README. Token and external authentication require HTTPS, except for localhost coordinators. Never put a real access token in an issue.

## Do session properties persist?

Trino session properties set with `SET SESSION` are retained for later queries that share a Tabularis session, and state is isolated by session and connection. Other protocol state, such as `USE` catalog changes, role changes, prepared statements and transaction IDs, is not retained yet.

## How do I build and test it?

You need Rust, and Docker Compose for the local Trino fixture. The README lists the build commands and the Rust checks, and [MANUAL_TEST_PLAN.md](MANUAL_TEST_PLAN.md) covers app checks such as metadata browsing, pagination and cancellation.

## How do I report a problem?

Search the existing issues first. If nothing matches, open a new issue with your Tabularis and plugin versions, the connection settings with secrets removed, what you expected, what happened, and the Trino query ID if you have one.
