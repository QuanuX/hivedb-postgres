// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#include <hivedb/postgres.hpp>
#include <libpq-fe.h>

namespace hivedb::pipeline {
namespace {
using Reply = std::unique_ptr<PGresult, decltype(&PQclear)>;
class Postgres final : public Sink {
  std::unique_ptr<PGconn, decltype(&PQfinish)> db{PQconnectdb(""), PQfinish};
  bool copying = false;
  Reply command(const char *q) {
    Reply r(PQexec(db.get(), q), PQclear);
    if (!r)
      throw Error(Errc::io, "PostgreSQL connection lost");
    return r;
  }
  static void check(PGresult *r, bool valid) {
    if (!valid) {
      const char *code = PQresultErrorField(r, PG_DIAG_SQLSTATE);
      throw Error(Errc::io,
                  std::string("PostgreSQL request failed, SQLSTATE ") +
                      (code ? code : "unknown"));
    }
  }
  void put(std::string_view bytes) {
    if (bytes.size() > INT32_MAX ||
        PQputCopyData(db.get(), bytes.data(), static_cast<int>(bytes.size())) !=
            1)
      throw Error(Errc::io, "PostgreSQL binary transfer failed");
  }
  // The COPY wire format uses signed lengths and network byte order.
  template <class T> static void encode(std::string &s, T value) {
    auto n = static_cast<std::make_unsigned_t<T>>(value);
    for (auto i = sizeof(T); i > 0; --i)
      s.push_back(static_cast<char>(n >> (8 * (i - 1))));
  }

public:
  Postgres() {
    if (!db || PQstatus(db.get()) != CONNECTION_OK)
      throw Error(
          Errc::io,
          "cannot connect to PostgreSQL using the selected libpq service");
  }
  Engine engine() const noexcept override { return Engine::postgres; }
  Results sql(const std::string &q) override {
    // PostgreSQL treats nested BEGIN as a warning. A subsequent pipeline
    // COMMIT or ROLLBACK would then finish a transaction owned by the caller.
    if (q == "BEGIN") {
      const auto status = PQtransactionStatus(db.get());
      if (status == PQTRANS_UNKNOWN)
        throw Error(Errc::io, "PostgreSQL connection lost");
      if (status != PQTRANS_IDLE)
        throw Error(Errc::conflict, "PostgreSQL connection is not idle");
    }
    auto r = command(q.c_str());
    auto state = PQresultStatus(r.get());
    check(r.get(), state == PGRES_COMMAND_OK || state == PGRES_TUPLES_OK);
    if (q == "COMMIT" && std::string_view(PQcmdStatus(r.get())) != "COMMIT")
      throw Error(Errc::io, "PostgreSQL transaction did not commit");
    Results rows;
    for (int i = 0; i < PQntuples(r.get()); ++i) {
      auto &row = rows.emplace_back();
      for (int j = 0; j < PQnfields(r.get()); ++j) {
        if (PQgetisnull(r.get(), i, j))
          throw Error(Errc::conflict, "unexpected null checkpoint");
        row.emplace_back(PQgetvalue(r.get(), i, j));
      }
    }
    return rows;
  }
  void begin_rows() override {
    auto r = command("COPY pg_temp.hive_pipe_stage FROM STDIN (FORMAT BINARY)");
    check(r.get(), PQresultStatus(r.get()) == PGRES_COPY_IN);
    copying = true;
    put({"PGCOPY\n\377\r\n\0\0\0\0\0\0\0\0\0", 19});
  }
  void stage(std::span<const Event> batch) override {
    std::string data;
    data.reserve(65536);
    auto length = [&](std::int32_t n) { encode(data, n); };
    auto field = [&](std::optional<std::int64_t> v) {
      if (v) {
        length(8);
        encode(data, *v);
      } else
        length(-1);
    };
    for (const auto &r : batch) {
      encode(data, std::int16_t(6));
      length(8);
      encode(data, r.seq);
      field(r.ingress);
      field(r.exchange);
      length(2);
      encode(data, r.kind);
      field(r.value);
      if (r.kind) {
        length(static_cast<std::int32_t>(r.payload.size()));
        if (r.payload.size() > 65536) {
          put(data);
          data.clear();
          put(r.payload);
        } else
          data.append(r.payload);
      } else
        length(-1);
      if (data.size() >= 65536) {
        put(data);
        data.clear();
      }
    }
    if (!data.empty())
      put(data);
  }
  void end_rows() override {
    put({"\377\377", 2});
    if (PQputCopyEnd(db.get(), nullptr) != 1)
      throw Error(Errc::io, "cannot end PostgreSQL COPY");
    copying = false;
    Reply r(PQgetResult(db.get()), PQclear);
    Reply extra(PQgetResult(db.get()), PQclear);
    check(r.get(), r && !extra && PQresultStatus(r.get()) == PGRES_COMMAND_OK);
  }
  void abort() noexcept override {
    if (copying) {
      (void)PQputCopyEnd(db.get(), "aborted");
      copying = false;
      while (auto *result = PQgetResult(db.get()))
        PQclear(result);
    }
    PQclear(PQexec(db.get(), "ROLLBACK"));
  }
};
} // namespace
std::unique_ptr<Sink> postgres(const std::filesystem::path &unused) {
  if (!unused.empty())
    throw Error(Errc::invalid_input, "use libpq service settings");
  return std::make_unique<Postgres>();
}
} // namespace hivedb::pipeline
