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

#include <utility>

#include "catalog/definition.h"
#include "catalog/source.h"
#include "catalog/view.h"
#include "iresearch/common/string_util.hpp"
#include "iresearch/function/table/catalog_listing.hpp"
#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "search/store.h"
#include "search/store_options.h"

namespace duckdb {
namespace {

namespace catalog = sdb::catalog;

using catalog::Kind;
using catalog::NameSet;

struct ListedPlace {
  catalog::ObjectPtr object;

  const catalog::ServerDefinition* Server() const {
    return object->If<catalog::ServerDefinition>();
  }
};

InsertionOrderPreservingMap<std::string> OptionsOf(const ListedPlace& row) {
  InsertionOrderPreservingMap<std::string> options;
  const auto* server = row.Server();
  const auto& values =
    server ? server->options
           : row.object->As<catalog::DatabaseDefinition>().options;
  for (const auto& [name, value] : values) {
    if (!server || !catalog::IsPassword(*server, name)) {
      options.insert(name, value.ToString());
    }
  }
  return options;
}

constexpr std::tuple kPlaceColumns{
  Col{"database_name",
      [](const auto& row) -> const auto& { return row.object->header.name; }},
  Col{"database_oid", [](const auto& row) { return row.object->header.oid; }},
  Col{"comment",
      [](const auto& row) { return NonEmptyText(row.object->header.comment); }},
  Col{"internal", [](const auto&) { return false; }},
  Col{"temporary",
      [](const auto& row) {
        return catalog::IsSession(row.object->header.oid);
      }},
  Col{"type",
      [](const auto& row) -> std::string_view {
        return row.Server() ? catalog::SourceKindOf(*row.object).name
                            : "serenedb";
      }},
  Col{"readonly",
      [](const auto& row) {
        const auto* server = row.Server();
        if (!server) {
          return false;
        }
        const auto it = server->options.find("read_only");
        return !catalog::SourceKindOf(*row.object).make ||
               (it != server->options.end() && BooleanValue::Get(it->second));
      }},
  Col{"options", OptionsOf},
};

template<typename Each>
void ForEachPlace(const catalog::CatalogView& view, Each&& each) {
  view.Stored().ForEachIn(0, NameSet::Places, each);
  view.Session().ForEachIn(0, NameSet::Places, each);
}

ListedRows<ListedPlace> ListPlaces(ClientContext& context,
                                   TableFunctionInitInput&) {
  std::vector<ListedPlace> rows;
  ForEachPlace(context.View(),
               [&](std::string_view, const catalog::ObjectPtr& place) {
                 rows.push_back({place});
               });
  return rows;
}

constexpr std::tuple kSchemaColumns{
  Col{"oid", listed::kSchemaOid},
  Col{"database_name", listed::kDatabaseName},
  Col{"database_oid", listed::kDatabaseOid},
  Col{"schema_name", listed::kSchemaName},
  Col{"comment",
      [](const auto& row) {
        return row.object ? NonEmptyText(row.object->header.comment) : nullptr;
      }},
  Col{"internal", listed::kInternal},
  Col{"temporary", listed::kTemporary},
  Col{"sql", [](const auto&) { return std::optional<std::string_view>{}; }},
};

CatalogRows<ListedObject> ListSchemas(ClientContext& context,
                                      TableFunctionInitInput& input) {
  auto listed = ListCatalog(context, input);
  std::vector<ListedObject> rows;
  rows.reserve(listed->schemas.size());
  for (const auto& schema : listed->schemas) {
    rows.push_back({
      .schema = &schema,
      .object = schema.view ? schema.view->Find(schema.oid) : nullptr,
    });
  }
  return {std::move(listed), std::move(rows)};
}

struct ListedSize {
  std::string name;
  std::string memory_usage;
  std::string memory_limit;
  uint64_t bytes = 0;
  uint32_t block_size = 0;
};

constexpr std::tuple kSizeColumns{
  Col{"database_name", &ListedSize::name},
  Col{"database_size",
      [](const auto& row) {
        return StringUtil::BytesToHumanReadableString(row.bytes);
      }},
  Col{"block_size", &ListedSize::block_size},
  Col{"memory_usage", &ListedSize::memory_usage},
  Col{"memory_limit", &ListedSize::memory_limit},
};

uint64_t BytesOf(const catalog::CatalogView& view,
                 const catalog::Object& database) {
  uint64_t bytes = 0;
  const auto add = [&](std::string_view, const catalog::ObjectPtr& relation) {
    const auto kind = relation->header.kind;
    if (kind == Kind::Table || (kind == Kind::Index && relation->running)) {
      bytes += relation->RunningAs<sdb::search::Store>().GetStats().indexSize;
    }
  };
  view.ForEachIn(database.header.oid, NameSet::Schemas,
                 [&](std::string_view, const catalog::ObjectPtr& schema) {
                   view.ForEachIn(schema->header.oid, NameSet::Relations, add);
                 });
  return bytes;
}

ListedRows<ListedSize> ListSizes(ClientContext& context,
                                 TableFunctionInitInput&) {
  auto& buffers = BufferManager::GetBufferManager(context);
  const auto usage =
    StringUtil::BytesToHumanReadableString(buffers.GetUsedMemory());
  const auto max_memory = buffers.GetMaxMemory();
  const auto limit = max_memory == static_cast<idx_t>(-1)
                       ? std::string{"Unlimited"}
                       : StringUtil::BytesToHumanReadableString(max_memory);
  const auto& view = context.View();
  std::vector<ListedSize> rows;
  ForEachPlace(view, [&](std::string_view name,
                         const catalog::ObjectPtr& place) {
    if (const auto* database = place->If<catalog::DatabaseDefinition>()) {
      rows.push_back({
        .name = std::string{name},
        .memory_usage = usage,
        .memory_limit = limit,
        .bytes = BytesOf(view, *place),
        .block_size = sdb::search::OptionsOf(database->options).block_size,
      });
    }
  });
  return rows;
}

}  // namespace

TableFunction SdbDatabases() {
  auto function =
    ListingFunction<kPlaceColumns, ListPlaces>("sdb_databases");
  function.required_capability = RoleCapability::Superuser;
  return function;
}

TableFunction SdbSchemas() {
  return CatalogListing<kSchemaColumns, ListSchemas>("sdb_schemas");
}

TableFunction PragmaDatabaseSize() {
  auto function =
    ListingFunction<kSizeColumns, ListSizes>("pragma_database_size");
  function.required_capability = RoleCapability::Superuser;
  return function;
}

}  // namespace duckdb
