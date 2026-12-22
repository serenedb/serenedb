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

#pragma once

#include <iresearch/catalog/catalog_entry_retriever.hpp>
#include <iresearch/catalog/permissions.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <memory>
#include <utility>
#include <vector>

#include "catalog/catalog.h"
#include "utils/run_history.h"

namespace sdb::connector {

inline constexpr auto kRunStart = [](const utils::RunRecord& run) {
  return duckdb::timestamp_tz_t{run.start};
};
inline constexpr auto kRunFinish = [](const utils::RunRecord& run) {
  return duckdb::timestamp_tz_t{run.finish};
};

template<typename Entry, typename Run>
std::vector<Run> VisibleRuns(duckdb::ClientContext& context,
                             const duckdb::TableFunctionInitInput& input,
                             std::vector<Run> runs) {
  const auto& role = duckdb::Role(context, input.bound_role);
  const duckdb::CatalogEntryRetriever retriever{context, role};
  irs::containers::FlatHashMap<duckdb::idx_t,
                               std::shared_ptr<duckdb::AttachedDatabase>>
    databases;
  for (auto& database :
       duckdb::DatabaseManager::Get(context).GetDatabases(context)) {
    if (catalog::IsSereneDB(database->GetCatalog()) &&
        retriever.Shows(*database)) {
      databases.emplace(database->oid, std::move(database));
    }
  }
  std::erase_if(runs, [&](const Run& run) {
    const auto database = databases.find(run.database_oid);
    if (database == databases.end()) {
      return true;
    }
    if (role.is_superuser) {
      return false;
    }
    auto& catalog =
      database->second->GetCatalog().template Cast<catalog::SereneDBCatalog>();
    const auto entry = catalog.template FindIn<Entry>(
      catalog.GetCatalogTransaction(context), run.oid);
    return !entry || !retriever.Shows(*entry);
  });
  return runs;
}

}  // namespace sdb::connector
