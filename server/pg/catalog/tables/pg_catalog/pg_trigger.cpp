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

#include <ranges>
#include <string_view>

#include "pg/catalog/tables/tables.h"
#include "pg/catalog/utils/columns.h"

using sdb::catalog::Kind;
using sdb::catalog::Object;
using sdb::catalog::TriggerDefinition;

namespace sdb::pg {
namespace {

constexpr Kind kTriggers[] = {Kind::Trigger};

constexpr SystemIndex kTriggerIndexes[] = {
  {kPgTriggerSql["oid"], SystemLookup::Object},
  {kPgTriggerSql["tgrelid"], SystemLookup::Dependents},
};

int16_t TriggerType(const TriggerDefinition& trigger) {
  constexpr int16_t kRow = 1 << 0;
  constexpr int16_t kBefore = 1 << 1;
  constexpr int16_t kInsert = 1 << 2;
  constexpr int16_t kDelete = 1 << 3;
  constexpr int16_t kUpdate = 1 << 4;
  constexpr int16_t kInstead = 1 << 6;
  int16_t type = 0;
  if (trigger.for_each == duckdb::TriggerForEach::ROW) {
    type |= kRow;
  }
  switch (trigger.timing) {
    case duckdb::TriggerTiming::BEFORE:
      type |= kBefore;
      break;
    case duckdb::TriggerTiming::AFTER:
      break;
    case duckdb::TriggerTiming::INSTEAD_OF:
      type |= kInstead;
      break;
  }
  for (const auto event : trigger.events) {
    switch (event) {
      case duckdb::TriggerEventType::INSERT_EVENT:
        type |= kInsert;
        break;
      case duckdb::TriggerEventType::DELETE_EVENT:
        type |= kDelete;
        break;
      case duckdb::TriggerEventType::UPDATE_EVENT:
        type |= kUpdate;
        break;
    }
  }
  return type;
}

char Tgenabled(duckdb::TriggerFiring firing) {
  switch (firing) {
    case duckdb::TriggerFiring::ORIGIN:
      return 'O';
    case duckdb::TriggerFiring::DISABLED:
      return 'D';
    case duckdb::TriggerFiring::REPLICA:
      return 'R';
    case duckdb::TriggerFiring::ALWAYS:
      return 'A';
  }
}

struct Trigger {
  const Object& relation;
  const Object& object;
  const TriggerDefinition& trigger;
};

class PgTrigger final : public SystemTableScan<kPgTriggerSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Schemas,
    .kinds = kTriggers,
    .indexes = kTriggerIndexes,
  }};

  static constexpr auto kTrigger = Shape<kSql, const Trigger>(
    Col<"oid">([](const auto& row) { return row.object.header.oid; }),
    Col<"tgrelid">([](const auto& row) { return row.relation.header.oid; }),
    Col<"tgname">([](const auto& row) { return kName(row.object); }),
    Col<"tgtype">([](const auto& row) { return TriggerType(row.trigger); }),
    Col<"tgenabled">(
      [](const auto& row) { return Tgenabled(row.trigger.firing); }),
    Col<"tgattr">([](const auto& row, SystemScan& scan) {
      return row.trigger.columns |
             std::views::transform(
               [&context = scan.Context(),
                &relation = row.relation](catalog::Oid column) {
                 return AttnumOf(context, relation, column);
               });
    }),
    Col<"tgoldtable">([](const auto& row) {
      return NonEmpty<std::string_view>(row.trigger.old_table);
    }),
    Col<"tgnewtable">([](const auto& row) {
      return NonEmpty<std::string_view>(row.trigger.new_table);
    }));

  void Row(const Object& object, const TriggerDefinition& trigger) {
    Emit<kTrigger>({View().Get(object.header.parent), object, trigger});
  }
};

}  // namespace

constinit const SystemTable gPgTrigger = SystemTableOf<PgTrigger>();

}  // namespace sdb::pg
