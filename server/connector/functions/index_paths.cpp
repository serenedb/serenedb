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

#include "connector/functions/index_paths.hpp"

#include <absl/algorithm/container.h>

#include <cstdint>
#include <iresearch/function/table/catalog_listing.hpp>
#include <iresearch/index/path_fields.hpp>
#include <iresearch/index/path_tree.hpp>
#include <iresearch/main/client_context.hpp>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "catalog/definition.hpp"
#include "catalog/rights.hpp"
#include "connector/table_columns.hpp"
#include "search/index_form.hpp"
#include "search/store.hpp"
#include "search/store_version.hpp"

namespace sdb::connector {
namespace {

namespace listed = duckdb::listed;

using catalog::Object;
using duckdb::Col;

struct ListedPath : duckdb::ListedObject {
  uint64_t segment = 0;
  const std::string* column = nullptr;
  std::string path;
};

constexpr std::tuple kPathColumns{
  Col{"database_name", listed::kDatabaseName},
  Col{"schema_name", listed::kSchemaName},
  Col{"index_name", listed::kName},
  Col{"segment", &ListedPath::segment},
  Col{"column_name", &ListedPath::column},
  Col{"path", &ListedPath::path},
};

const std::string* ReadableColumn(const catalog::CatalogView& view,
                                  const catalog::RoleAccess& role,
                                  const Object& relation,
                                  const search::IndexForm& form,
                                  irs::field_id root) {
  const auto key = absl::c_find_if(
    form.keys, [&](const auto& each) { return each.field == root; });
  if (key == form.keys.end()) {
    return nullptr;
  }
  const auto name_of = [&](const auto& column) {
    return catalog::Check(view, role, relation, {&column.oid, 1},
                          catalog::AclMode::Select)
             ? &column.name
             : nullptr;
  };
  const auto* table = relation.If<catalog::TableDefinition>();
  return table ? name_of(*FindColumn(*table, key->column))
               : name_of(
                   relation.As<catalog::ViewDefinition>().columns[key->column]);
}

void AddPaths(const duckdb::ListedObject& index,
              const catalog::RoleAccess& role, std::vector<ListedPath>& rows) {
  const auto& view = *index.schema->view;
  const auto& relation = view.Get(index.object->header.parent);
  const auto& form = *index.object->As<catalog::IndexDefinition>().form;
  const auto& holder =
    relation.header.kind == catalog::Kind::Table ? relation : *index.object;
  const auto state = holder.RunningAs<search::Store>().State();
  for (const auto& segment : state->Segments()) {
    const auto* paths = segment.Base().Field(irs::field_limits::kPaths);
    if (!paths) {
      continue;
    }
    auto root = irs::field_limits::invalid();
    const std::string* column = nullptr;
    for (auto it = paths->iterator(); it->next();) {
      const auto key = it->value();
      if (const auto key_root = irs::PathKeyRoot(key); key_root != root) {
        root = key_root;
        column = ReadableColumn(view, role, relation, form, root);
      }
      if (column) {
        rows.push_back(
          {index, segment.Id(), column, irs::PathText(irs::PathKeyPath(key))});
      }
    }
  }
}

duckdb::CatalogRows<ListedPath> ListIndexPaths(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
  auto listed = duckdb::ListCatalog(context, input);
  std::vector<ListedPath> rows;
  for (const auto& index :
       duckdb::ListObjects(context, listed, catalog::NameSet::Relations,
                           {catalog::Kind::Index})) {
    AddPaths(index, *listed.role, rows);
  }
  return {std::move(listed), std::move(rows)};
}

}  // namespace

void RegisterIndexPathsFunction(duckdb::BuiltinFunctions& loader) {
  auto function =
    duckdb::CatalogListing<kPathColumns, ListIndexPaths>("sdb_index_paths");
  function.required_capability = duckdb::RoleCapability::None;
  loader.AddFunction(std::move(function));
}

}  // namespace sdb::connector
