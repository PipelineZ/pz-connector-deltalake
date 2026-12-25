# Changelog

## [Unreleased]

## [0.6.1] - 2026-12-25

### Fixed

- Azure reads that sign in with an identity (a client id, or an account name alone) work on hosts such as
  Azure Container Apps: DuckDB gets a storage token the connector fetches (#15).

### Changed

- pz packages 0.31.1, DeltaLake.Net 0.33.4.
- Credentials in the connection schema are marked `writeOnly`.
- `merge` and `replace` on Azure Blob are proven against the Azurite emulator (3.38.0).

## [0.6.0] - 2026-11-24

### Added

- The sink declares `NestedTypes`: list, struct and map columns (and fixed-size lists, written as Delta
  lists) are written with nulls at every level and read back by delta-rs and DuckDB.
- A nested column used as a merge key or a partition column is refused by name ("a merge key must be a
  flat value", "a partition column must be a flat value").
