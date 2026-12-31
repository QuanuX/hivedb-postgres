# QuanuX HiveDB PostgreSQL connector 0.2.0

This independent C++26 adapter streams verified HiveDB batches into PostgreSQL using libpq binary COPY. Select the destination with a libpq service or PG environment variables. Keep credentials outside arguments and source files. It preserves tick values, original FIX bytes and native sparse records. The source remains authoritative.

## Install

Use CMake 3.31+, [HiveDBPipeline](https://github.com/QuanuX/hivedb-pipeline) and all its prerequisites. Provide PostgreSQL client headers and libpq in your development environment. Use the corresponding library installation on the runtime host.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$prefix" \
  "-DCMAKE_PREFIX_PATH=$pipeline;$core;$sdk;$arrow_adapter;$apache_arrow;$database_sdk"
cmake --build build --parallel
cmake --install build
"$prefix/bin/hive-postgres" "$capture" "$file_id" "$root" --verify-prefix
```

Pin the ID and root from the producer's trusted handoff. Use a closed D02 file or the complete record directory. The destination transaction commits the new rows and checkpoint together. A retry with the same pins inserts no duplicates. Check the [transfer contract](https://github.com/QuanuX/hivedb-pipeline#transfer-contract) for schema, byte bounds and restart behavior. Supplied paths and connections are trusted.

Call `sync` on an idle connection. It owns its transaction and rejects a pending caller transaction before issuing any SQL. The caller retains control of that transaction, including its rollback.

For an installed C++ consumer use `find_package(HiveDBPostgres 0.2.0 EXACT CONFIG REQUIRED)` and link `HiveDB::postgres`.

```cpp
#include <hivedb/postgres.hpp>

auto project(const std::filesystem::path &source, const hivedb::pipeline::Options &pins) {
  auto sink = hivedb::pipeline::postgres();
  return hivedb::pipeline::sync(*sink, source, pins);
}
```

Copyright (c) 2026 QuanuX. AGPL-3.0-only. QuanuX does not accept outside contributions.
