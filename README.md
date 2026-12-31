<div align="center">
  <a href="https://quanux.org/HiveDB"><img src="assets/hivedb-hero-terminal.svg" width="100%" alt="QuanuX HiveDB · PostgreSQL connector · Publish a verified prefix to a reporting database."></a>
  <img src="assets/hivedb-pillars-matrix.svg" width="100%" alt="Capture · D02 events · Keep latency-sensitive writes local → Transfer · Binary COPY · Stage the next prefix → Publication · One transaction · Commit checkpoint and events">
  <img src="assets/hivedb-formal-specs.svg" width="100%" alt="HiveDBPostgres · HiveDB::postgres · CMake 3.31+   /   POSIX">
</div>

<div align="center">

# QuanuX HiveDB · PostgreSQL connector

**Can the reporting desk see the same cutoff?**

[Worked example](#worked-example) · [Install](#rolling-install) · [Build from source](#build-from-source) · [HiveDB core](https://github.com/QuanuX/HiveDB) · [Downloads](https://quanux.org/HiveDB#install)

</div>

A reporting database can serve many readers while a dedicated connector advances the projection. Store the decision’s capture key and last processed arrival so an analyst can query the same prefix later.

## Worked example

For a tick capture identified by `7:1:42`, reconstruct the last eligible tick at exchange time 85 through arrival 4. Ordering by both columns gives the latest visible arrival when two ticks share an exchange timestamp.

```sql
SELECT arrival_seq, exchange_ns, tick_value
FROM hivedb_pipe_v1.events
WHERE capture = '7:1:42' AND kind = 0
  AND exchange_ns <= 85 AND arrival_seq <= 4
ORDER BY exchange_ns DESC, arrival_seq DESC
LIMIT 1;
```

## Rolling install

This selection builds **HiveDBPostgres 0.2.0** in the HiveDB rolling distribution. The RC4 bundle pairs the 0.2.0 extensions with the 0.1.0 native SDK. On Linux or macOS, provide CMake 3.31+, a C++26 toolchain and the [prerequisites below](#build-from-source).

```sh
conda create -n hivedb --override-channels -c QuanuX/label/rolling hivedb
conda activate hivedb
hive-plugins install --plugin postgres
export PATH="$CONDA_PREFIX/opt/hivedb/0.2.0rc4/bin:$PATH"
```

The installer includes HiveDB dependencies. Supply external development libraries separately. Use the paths printed by the installer if your prefix or release changes. To select this frozen beta in a fresh environment, use `-c QuanuX/label/beta hivedb=0.2.0rc4` in place of the rolling channel and package above.

This independent C++26 adapter streams verified HiveDB batches into PostgreSQL using libpq binary COPY. Select the destination with a libpq service or PG environment variables. Keep credentials outside arguments and source files. It preserves tick values, original FIX bytes and native sparse records. The source remains authoritative.

## Build from source

Use CMake 3.31+, `HiveDBPipeline` and all its prerequisites. Provide PostgreSQL client headers and libpq in your development environment. Use the corresponding library installation on the runtime host.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$prefix" \
  "-DCMAKE_PREFIX_PATH=$pipeline;$core;$sdk;$arrow_adapter;$apache_arrow;$database_sdk"
cmake --build build --parallel
cmake --install build
"$prefix/bin/hive-postgres" "$capture" "$file_id" "$root" --verify-prefix
```

Pin the ID and root from the producer's trusted handoff. Use a closed D02 file or the complete record directory. The destination transaction commits the new rows and checkpoint together. A retry with the same pins inserts no duplicates. The [transfer contract](#transfer-contract) covers the schema, byte bounds and restart behavior. Supplied paths and connections are trusted.

Call `sync` on an idle connection. It owns its transaction and rejects a pending caller transaction before issuing any SQL. The caller retains control of that transaction, including its rollback.

For an installed C++ consumer use `find_package(HiveDBPostgres 0.2.0 EXACT CONFIG REQUIRED)` and link `HiveDB::postgres`.

```cpp
#include <hivedb/postgres.hpp>

auto project(const std::filesystem::path &source, const hivedb::pipeline::Options &pins) {
  auto sink = hivedb::pipeline::postgres();
  return hivedb::pipeline::sync(*sink, source, pins);
}
```

## Transfer contract

Provide an independent file ID and native root for the exact source. Keep the closed source available through reconciliation. `sync` uses a caller-owned connection and one transaction per invocation. Use a separate connection per consumer. Pulling a batch waits for the previous synchronous stage call. Defaults are 8,192 rows and a 16 MiB native byte limit on record batches. A larger single record needs an explicit bound. The verified source image, Arrow allocations, database transaction and temporary table have separate memory and disk costs.

The destination owns schema `hivedb_pipe_v1`. Use an empty dedicated database or a trusted schema owned by the connector. The role must be able to create the schema, tables and temporary staging table and perform the reads and writes below. Keep other writers out of the two projection tables. Use the source system's own backups and receipts.

- `heads` binds a decimal `stream:epoch:file_id` capture key to its form, D02 generation, root and last committed arrival.
- `events` stores that key, arrival sequence, ingress and nullable exchange times, numeric kind, signed tick value and binary payload. Kind 0 is a tick, 1 a raw FIX message and 2 a native sparse record. Keeping original bytes preserves repeated tags and null versus empty fields.
- Reopening checks the checkpoint against an actual ancestor receipt and the destination sequence range. Only new arrivals are sent. Record verification reads referenced objects even on a retry. Use `--verify-prefix` for a full comparison of existing destination values before appending. Ordinary incremental mode assumes access-controlled destination contents.
- A changed source history, incomplete prefix, invalid row or failed copy aborts the transaction. The committed checkpoint advances with the rows. A disconnect during commit returns an uncertain outcome. Reconnect with the identical immutable input and pins to reconcile. The caller selects the retry policy. Concurrent conflicting transactions may need a retry.
- The CLI prints the committed frontier, newly inserted rows, staged batch count and selected native root. Empty captures and legacy D01 are outside this publication contract.

## Ownership and license

**Copyright © 2026 QuanuX.** QuanuX develops and maintains HiveDB and does not accept outside contributions.

QuanuX licenses this component under the [GNU Affero General Public License, version 3 only](LICENSE) (`AGPL-3.0-only`). See [NOTICE](NOTICE) for attribution.
