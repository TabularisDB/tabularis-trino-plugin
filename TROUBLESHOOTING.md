# Troubleshooting

This guide covers common problems when installing or using the Trino plugin for Tabularis.

## The plugin does not appear in Tabularis

1. Confirm that you installed the plugin with the command or download for your platform from the README.
2. Restart Tabularis after installing.
3. Check that the plugin file is in the location Tabularis expects and has not been blocked by your operating system.
4. Reinstall the latest release if the plugin was built for a different platform.

## Connection to Trino fails

1. Check the host, port, catalogue and schema in the connection settings.
2. Confirm that the Trino coordinator is reachable from your machine and that any VPN or proxy you need is active.
3. Check whether your cluster needs authentication or TLS, and confirm those settings match the cluster.
4. Try a simple query such as `SHOW CATALOGS` before browsing tables.

## Catalogues or tables are missing

Confirm that the user you connect as has permission to see the catalogue and schema. Refresh the tree after changing connection settings, and check that you selected the right catalogue for the table you expect.

## Queries fail or time out

Run the same query in a smaller form first, with a limit, to separate a plugin problem from a cluster problem. Note the Trino version, the query, and the full error when you report it. Remove passwords and tokens before posting.

## Building from source fails

Use the Rust toolchain pinned in `rust-toolchain.toml`, build from the repository root, and read the first compiler error. Later errors often follow from that one.
