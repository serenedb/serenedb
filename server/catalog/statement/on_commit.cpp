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

#include "server/catalog/statement/on_commit.hpp"

#include <absl/algorithm/container.h>

#include <utility>
#include <vector>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/statement/change.hpp"
#include "server/catalog/statement/drop.hpp"
#include "server/parser/on_commit.hpp"
#include "server/storage/store.hpp"
#include "server/storage/writes.hpp"

namespace sdb::catalog {
namespace {

const Object* TemporaryTable(const Transaction& transaction, Oid oid,
                             duckdb::OnCommit on_commit) {
  const auto* object = IsSession(oid) ? transaction.Newest(oid) : nullptr;
  const auto* table = object ? object->If<TableDefinition>() : nullptr;
  return table && table->on_commit == on_commit ? object : nullptr;
}

void CheckReferencing(const Transaction& transaction, const Object& emptied) {
  const auto oid = emptied.header.oid;
  transaction.ForEachNewestReferring(oid, Kind::Table, [&](const Object& by) {
    const auto& table = by.As<TableDefinition>();
    if (table.on_commit != duckdb::OnCommit::DeleteRows &&
        absl::c_any_of(table.constraints, [&](const Constraint& constraint) {
          return constraint.referenced_table == oid;
        })) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("unsupported ON COMMIT and foreign key combination"),
        ERR_DETAIL("Table \"", by.header.name, "\" references \"",
                   emptied.header.name,
                   "\", but they do not have the same ON COMMIT setting."));
    }
  });
}

}  // namespace

void EndTemporaryTables(duckdb::ClientContext& context,
                        Transaction& transaction) {
  std::vector<const Object*> emptied;
  transaction.Writes().ForEachWritten([&](Oid oid) {
    if (const auto* table =
          TemporaryTable(transaction, oid, duckdb::OnCommit::DeleteRows)) {
      emptied.push_back(table);
    }
  });
  for (const auto* table : emptied) {
    CheckReferencing(transaction, *table);
    transaction.Writes().Discard(table->RunningAs<search::Store>());
  }
  std::vector<Dropped> dropped;
  irs::containers::FlatHashSet<Oid> found;
  transaction.ForEachMade([&](Oid oid) {
    const auto* table =
      TemporaryTable(transaction, oid, duckdb::OnCommit::Drop);
    if (table && found.insert(oid).second) {
      dropped.push_back({.object = table});
    }
  });
  if (!dropped.empty()) {
    Change change{context};
    Drop(change, dropped, true);
    change.ForgetNotices();
    std::move(change).Apply();
  }
}

}  // namespace sdb::catalog
