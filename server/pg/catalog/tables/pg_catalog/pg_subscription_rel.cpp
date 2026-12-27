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

#include <absl/algorithm/container.h>

#include <optional>

#include "pg/catalog/tables/tables.hpp"
#include "pg/catalog/utils/lookup.hpp"

using sdb::catalog::NameSet;
using sdb::catalog::NameView;
using sdb::catalog::Object;
using sdb::catalog::Oid;

namespace sdb::pg {
namespace {

constexpr SystemIndex kIndexes[] = {
  {kPgSubscriptionRelSql["srsubid"], SystemLookup::Object},
};

struct SubscribedRelation {
  Oid subscription = 0;
  Oid relation = 0;
  const catalog::TableProgress& progress;
};

class PgSubscriptionRel final : public SystemTableScan<kPgSubscriptionRelSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Place,
    .kinds = kSubscriptions,
    .indexes = kIndexes,
  }};

  static constexpr auto kRelation = Shape<kSql, const SubscribedRelation>(
    Col<"srsubid">(&SubscribedRelation::subscription),
    Col<"srrelid">(&SubscribedRelation::relation),
    Col<"srsubstate">([](const auto& row) { return row.progress.state; }),
    Col<"srsublsn">([](const auto& row) {
      const auto position = row.progress.position;
      return position == 0 ? std::nullopt : std::optional{position};
    }));

  void Row(const Object& object,
           const catalog::SubscriptionDefinition& definition) {
    const auto progress = ProgressOf(Context(), object);
    if (!progress.tables) {
      return;
    }
    const auto& version = Version();
    for (const auto& table : *progress.tables) {
      if (!absl::c_binary_search(definition.tables, table.table)) {
        continue;
      }
      const auto schema = version.Find(
        NameView{object.header.parent, NameSet::Schemas, table.table.schema});
      const auto relation =
        schema == 0 ? Oid{0}
                    : version.Find(
                        NameView{schema, NameSet::Relations, table.table.name});
      if (relation != 0) {
        Emit<kRelation>({object.header.oid, relation, table});
      }
    }
  }
};

}  // namespace

constinit const SystemTable gPgSubscriptionRel =
  SystemTableOf<PgSubscriptionRel>();

}  // namespace sdb::pg
