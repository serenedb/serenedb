////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <cstdint>
#include <optional>
#include <string_view>
#include <tuple>

#include "pg/catalog/engine/system_table.h"
#include "pg/catalog/tables/tables.h"
#include "pg/catalog/utils/lookup.h"
#include "pg/progress_registry.h"

namespace sdb::pg {
namespace {

constexpr SystemSqlColumn kSdbProgressColumns[] = {
  {"pid", kInt4, 0, false, false, 0, 0, SystemKey::None},
  {"datid", kOid, 0, false, false, 0, 0, SystemKey::None},
  {"usesysid", kOid, 0, false, false, 0, 0, SystemKey::None},
  {"usename", kName, 0, false, false, kCCollation, 0, SystemKey::None},
  {"datname", kName, 0, false, false, kCCollation, 0, SystemKey::None},
  {"state", kText, 0, false, false, kCCollation, 0, SystemKey::None},
  {"query", kText, 0, false, false, kCCollation, 0, SystemKey::None},
  {"backend_start_us", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"xact_start_us", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"query_start_us", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"state_change_us", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"percent", kFloat8, 0, false, false, 0, 0, SystemKey::None},
  {"rows_processed", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"rows_total", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"command", kText, 0, false, false, kCCollation, 0, SystemKey::None},
  {"io_type", kText, 0, false, false, kCCollation, 0, SystemKey::None},
  {"relid", kOid, 0, false, false, 0, 0, SystemKey::None},
  {"current_relid", kOid, 0, false, false, 0, 0, SystemKey::None},
  {"phase", kText, 0, false, false, kCCollation, 0, SystemKey::None},
  {"bytes_processed", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"bytes_total", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"tuples_processed", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"tuples_total", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"stage", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"stages_total", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"step", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"steps_total", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"items_processed", kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"items_total", kInt8, 0, false, false, 0, 0, SystemKey::None},
};

constexpr SystemSql kSdbProgressSql{.oid = kSdbProgressTable,
                                    .schema = "pg_catalog",
                                    .name = "sdb_progress",
                                    .relkind = 'r',
                                    .replident = 'n',
                                    .columns = kSdbProgressColumns};

SystemRows<ProgressSnapshot> LoadSnapshots(SystemScan&) {
  return ProgressRegistry::Instance().GetSnapshots();
}

constexpr std::tuple kProgressRole{Col<"pid">(&ProgressSnapshot::pid),
                                   Col<"usesysid">(&ProgressSnapshot::role),
                                   Col<"usename">(&ProgressSnapshot::user)};

constexpr std::tuple kProgressBase = std::tuple_cat(
  kProgressRole, std::tuple{Col<"datid">(&ProgressSnapshot::datid),
                            Col<"datname">(&ProgressSnapshot::database)});

constexpr auto kInsufficientPrivilege = Col<"query">(
  [](const auto&) { return std::string_view{"<insufficient privilege>"}; });

std::string_view StateName(BackendState state) {
  switch (state) {
    case BackendState::Idle:
      return "idle";
    case BackendState::Active:
      return "active";
    case BackendState::IdleInTransaction:
      return "idle in transaction";
    case BackendState::IdleInTransactionAborted:
      return "idle in transaction (aborted)";
  }
  return "";
}

std::optional<int64_t> MicrosOrNull(int64_t micros) {
  return micros == 0 ? std::nullopt : std::optional<int64_t>{micros};
}

constexpr std::tuple kProgressSession{
  Col<"state">([](const auto& s) { return StateName(s.status.state); }),
  Col<"query">(&ProgressSnapshot::query),
  Col<"backend_start_us">(&ProgressSnapshot::backend_start_us),
  Col<"xact_start_us">(
    [](const auto& s) { return MicrosOrNull(s.status.xact_start_us); }),
  Col<"query_start_us">(
    [](const auto& s) { return MicrosOrNull(s.status.query_start_us); }),
  Col<"state_change_us">(
    [](const auto& s) { return s.status.state_change_us; })};

constexpr std::tuple kProgressActive{
  Col<"rows_processed">(&ProgressSnapshot::rows_processed),
  Col<"rows_total">(&ProgressSnapshot::rows_total),
  Col<"tuples_processed">(&ProgressSnapshot::tuples_processed),
  Col<"bytes_processed">(&ProgressSnapshot::bytes_processed),
  Col<"percent">([](const auto& s) {
    return s.percent < 0 ? std::nullopt : std::optional<double>{s.percent};
  })};

constexpr std::tuple kProgressCommand{
  Col<"command">([](const auto& s) {
    return ProgressCommandName(static_cast<ProgressCommand>(s.command));
  }),
  Col<"io_type">([](const auto& s) {
    return ProgressIoTypeName(static_cast<ProgressIoType>(s.io_type));
  }),
  Col<"relid">(&ProgressSnapshot::relid),
  Col<"current_relid">(&ProgressSnapshot::current_relid),
  Col<"phase">([](const auto& s) {
    return ProgressPhaseName(static_cast<ProgressCommand>(s.command), s.phase);
  }),
  Col<"bytes_total">(&ProgressSnapshot::bytes_total),
  Col<"tuples_total">(&ProgressSnapshot::tuples_total),
  Col<"stage">(&ProgressSnapshot::stage),
  Col<"stages_total">(&ProgressSnapshot::stages_total),
  Col<"step">(&ProgressSnapshot::step),
  Col<"steps_total">(&ProgressSnapshot::steps_total),
  Col<"items_processed">(&ProgressSnapshot::items_processed),
  Col<"items_total">(&ProgressSnapshot::items_total)};

class SdbProgress final : public SystemTableScan<kSdbProgressSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{
    ArraySource<ProgressSnapshot>{&LoadSnapshots, {}, {}}};

  static constexpr auto kHiddenDatabase =
    Shape<kSql, const ProgressSnapshot>(kProgressRole, kInsufficientPrivilege);

  static constexpr auto kHidden =
    Shape<kSql, const ProgressSnapshot>(kProgressBase, kInsufficientPrivilege);

  static constexpr auto kIdle =
    Shape<kSql, const ProgressSnapshot>(kProgressBase, kProgressSession);

  static constexpr auto kActive = Shape<kSql, const ProgressSnapshot>(
    kProgressBase, kProgressSession, kProgressActive);

  static constexpr auto kCommand = Shape<kSql, const ProgressSnapshot>(
    kProgressBase, kProgressSession, kProgressActive, kProgressCommand);

  void Row(const ProgressSnapshot& s) {
    if (const auto database = FindDatabase(Context(), s.database);
        database && !Shows(*database)) {
      Emit<kHiddenDatabase>(s);
      return;
    }
    if (!ShowsActivityOf(s.role, s.database)) {
      Emit<kHidden>(s);
      return;
    }
    if (s.status.state != BackendState::Active) {
      Emit<kIdle>(s);
    } else if (static_cast<ProgressCommand>(s.command) ==
               ProgressCommand::None) {
      Emit<kActive>(s);
    } else {
      Emit<kCommand>(s);
    }
  }
};

}  // namespace

SystemTable gSdbProgress = SystemTableOf<SdbProgress>();

}  // namespace sdb::pg
