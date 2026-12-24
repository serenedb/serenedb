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

#include <magic_enum/magic_enum.hpp>

#include "catalog/builtin.h"
#include "catalog/definition.h"
#include "catalog/sequence.h"
#include "connector/relation_plan.hpp"
#include "iresearch/function/table/catalog_listing.hpp"
#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/main/client_context.hpp"

namespace duckdb {
namespace {

namespace catalog = sdb::catalog;

using catalog::Kind;
using catalog::NameSet;
using catalog::RemoteKind;

template<NameSet kSet, Kind... kKinds>
CatalogRows<ListedObject> ListLocal(ClientContext& context,
                                    TableFunctionInitInput& input) {
  auto listed = ListCatalog(context, input);
  auto rows = ListObjects(context, listed, kSet, {kKinds...});
  return {std::move(listed), std::move(rows)};
}

const catalog::TableDefinition* TableOf(const ListedObject& row) {
  return row.object ? row.object->If<catalog::TableDefinition>() : nullptr;
}

std::optional<size_t> CountRemoteColumns(const ListedObject& row) {
  const auto count = row.remote->columns.size();
  return count ? std::optional{count} : std::nullopt;
}

std::optional<size_t> CountColumns(const ListedObject& row) {
  if (row.remote) {
    return CountRemoteColumns(row);
  }
  const auto* table = TableOf(row);
  return table
           ? table->columns.size()
           : row.object->As<catalog::SystemTableDefinition>().columns.size();
}

size_t CountConstraints(const ListedObject& row, auto matches) {
  const auto* table = TableOf(row);
  return table ? absl::c_count_if(table->constraints, matches) : 0;
}

size_t CountIndexes(const ListedObject& row) {
  if (row.remote) {
    return row.remote->keys.size();
  }
  auto count = CountConstraints(
    row, [](const catalog::Constraint& each) { return each.IsKey(); });
  const auto oid = row.object->header.oid;
  row.schema->view->VersionOf(oid).ForEachIndex(
    oid, [&](const catalog::Object&) { ++count; });
  return count;
}

constexpr std::tuple kTableColumns{
  Col{"database_name", listed::kDatabaseName},
  Col{"database_oid", listed::kDatabaseOid},
  Col{"schema_name", listed::kSchemaName},
  Col{"schema_oid", listed::kSchemaOid},
  Col{"table_name", listed::kName},
  Col{"table_oid", listed::kOid},
  Col{"comment", listed::kComment},
  Col{"internal", listed::kInternal},
  Col{"temporary", listed::kTemporary},
  Col{"has_primary_key",
      [](const auto& row) {
        return row.remote
                 ? row.remote->primary_key
                 : CountConstraints(row, [](const auto& each) {
                     return each.type == catalog::Constraint::Type::Primary;
                   }) != 0;
      }},
  Col{"estimated_size",
      [](ClientContext& context, const auto& row) {
        return sdb::connector::RowsOf(context, RelationOf(row));
      }},
  Col{"column_count", CountColumns},
  Col{"index_count", CountIndexes},
  Col{"check_constraint_count",
      [](const auto& row) {
        return CountConstraints(row, [](const auto& each) {
          return each.type == catalog::Constraint::Type::Check;
        });
      }},
  Col{"sql", listed::kSql},
};

CatalogRows<ListedObject> ListTables(ClientContext& context,
                                     TableFunctionInitInput& input) {
  auto listed = ListCatalog(context, input);
  auto rows =
    ListObjects(context, listed, NameSet::Relations,
                {Kind::Table, Kind::SystemTable}, {RemoteKind::Table});
  return {std::move(listed), std::move(rows)};
}

struct ListedView : ListedObject {
  std::optional<size_t> CountColumns(ClientContext& context) {
    if (remote) {
      return CountRemoteColumns(*this);
    }
    if (!bound) {
      bound = true;
      try {
        columns = sdb::connector::ColumnsOf(context, RelationOf(*this)).size();
      } catch (const InterruptException&) {
        throw;
      } catch (const std::exception&) {
      }
    }
    return columns;
  }

  std::optional<size_t> columns;
  bool bound = false;
};

constexpr std::tuple kViewColumns{
  Col{"database_name", listed::kDatabaseName},
  Col{"database_oid", listed::kDatabaseOid},
  Col{"schema_name", listed::kSchemaName},
  Col{"schema_oid", listed::kSchemaOid},
  Col{"view_name", listed::kName},
  Col{"view_oid", listed::kOid},
  Col{"comment", listed::kComment},
  Col{"internal", listed::kInternal},
  Col{"temporary", listed::kTemporary},
  Col{"column_count",
      [](ClientContext& context, auto& row) {
        return row.CountColumns(context);
      }},
  Col{"sql", listed::kSql},
  Col{"is_bound",
      [](ClientContext& context, auto& row) {
        return static_cast<bool>(row.CountColumns(context));
      }},
};

CatalogRows<ListedView> ListViews(ClientContext& context,
                                  TableFunctionInitInput& input) {
  auto listed = ListCatalog(context, input);
  std::vector<ListedView> rows;
  for (auto& view : ListObjects(context, listed, NameSet::Relations,
                                {Kind::View}, {RemoteKind::View})) {
    rows.push_back({std::move(view)});
  }
  return {std::move(listed), std::move(rows)};
}

const catalog::SequenceDefinition& SequenceOf(const ListedObject& row) {
  return row.object->As<catalog::SequenceDefinition>();
}

constexpr std::tuple kSequenceColumns{
  Col{"database_name", listed::kDatabaseName},
  Col{"database_oid", listed::kDatabaseOid},
  Col{"schema_name", listed::kSchemaName},
  Col{"schema_oid", listed::kSchemaOid},
  Col{"sequence_name", listed::kName},
  Col{"sequence_oid", listed::kOid},
  Col{"comment", listed::kComment},
  Col{"temporary", listed::kTemporary},
  Col{"start_value", [](const auto& row) { return SequenceOf(row).start; }},
  Col{"min_value", [](const auto& row) { return SequenceOf(row).min; }},
  Col{"max_value", [](const auto& row) { return SequenceOf(row).max; }},
  Col{"increment_by", [](const auto& row) { return SequenceOf(row).increment; }},
  Col{"cycle", [](const auto& row) { return SequenceOf(row).cycle; }},
  Col{"last_value",
      [](const auto& row) {
        const auto value =
          row.object->template RunningAs<catalog::Counter>().Value();
        return value.called ? std::optional{value.last} : std::nullopt;
      }},
  Col{"sql", listed::kSql},
};

struct ListedIndex : ListedObject {
  const std::string* relation_name = nullptr;
  std::optional<catalog::Oid> table_oid;
};

std::optional<std::string> ExpressionsOf(const ListedIndex& row) {
  if (!row.object) {
    return std::nullopt;
  }
  const auto printer = PrinterOf(*row.schema, *row.object);
  const auto& keys = row.object->As<catalog::IndexDefinition>().keys;
  std::vector<Value> expressions;
  expressions.reserve(keys.size());
  for (size_t i = 0; i < keys.size(); ++i) {
    expressions.emplace_back(printer.IndexElement(*row.object, i));
  }
  return Value::LIST(LogicalType::VARCHAR, std::move(expressions)).ToString();
}

constexpr std::tuple kIndexColumns{
  Col{"database_name", listed::kDatabaseName},
  Col{"database_oid", listed::kDatabaseOid},
  Col{"schema_name", listed::kSchemaName},
  Col{"schema_oid", listed::kSchemaOid},
  Col{"index_name", listed::kName},
  Col{"index_oid", listed::kOid},
  Col{"table_name", &ListedIndex::relation_name},
  Col{"table_oid", &ListedIndex::table_oid},
  Col{"comment", listed::kComment},
  Col{"temporary", listed::kTemporary},
  Col{"is_unique",
      [](const auto& row) {
        return row.object &&
               row.object->template As<catalog::IndexDefinition>().unique;
      }},
  Col{"is_primary", [](const auto&) { return false; }},
  Col{"expressions", ExpressionsOf},
  Col{"sql", listed::kSql},
};

CatalogRows<ListedIndex> ListIndexes(ClientContext& context,
                                     TableFunctionInitInput& input) {
  auto listed = ListCatalog(context, input);
  std::vector<ListedIndex> rows;
  for (auto& index : ListObjects(context, listed, NameSet::Relations,
                                 {Kind::Index}, {RemoteKind::Index})) {
    ListedIndex row{std::move(index)};
    if (row.object) {
      const auto& relation = row.schema->view->Get(row.object->header.parent);
      row.relation_name = &relation.header.name;
      if (relation.header.kind == Kind::Table) {
        row.table_oid = relation.header.oid;
      }
    }
    rows.push_back(std::move(row));
  }
  return {std::move(listed), std::move(rows)};
}

struct ListedTrigger : ListedObject {
  const catalog::Object* table = nullptr;
  TriggerEventType event{};
};

const catalog::TriggerDefinition& TriggerOf(const ListedTrigger& row) {
  return row.object->As<catalog::TriggerDefinition>();
}

std::vector<std::string_view> TriggerColumnsOf(const ListedTrigger& row) {
  std::vector<std::string_view> names;
  const auto& table = row.table->As<catalog::TableDefinition>();
  for (const auto oid : TriggerOf(row).columns) {
    if (const auto* column = catalog::ColumnOf(table, oid)) {
      names.push_back(column->name);
    }
  }
  return names;
}

constexpr std::tuple kTriggerColumns{
  Col{"database_name", listed::kDatabaseName},
  Col{"database_oid", listed::kDatabaseOid},
  Col{"schema_name", listed::kSchemaName},
  Col{"schema_oid", listed::kSchemaOid},
  Col{"trigger_name", listed::kName},
  Col{"trigger_oid", listed::kOid},
  Col{"table_name",
      [](const auto& row) -> const auto& { return row.table->header.name; }},
  Col{"action_timing",
      [](const auto& row) {
        return magic_enum::enum_name(TriggerOf(row).timing);
      }},
  Col{"event_manipulation",
      [](const auto& row) { return magic_enum::enum_name(row.event); }},
  Col{"columns", TriggerColumnsOf},
  Col{"for_each",
      [](const auto& row) {
        return magic_enum::enum_name(TriggerOf(row).for_each);
      }},
  Col{"comment", listed::kComment},
  Col{"temporary", listed::kTemporary},
  Col{"sql", listed::kSql},
};

CatalogRows<ListedTrigger> ListTriggers(ClientContext& context,
                                        TableFunctionInitInput& input) {
  auto listed = ListCatalog(context, input);
  std::vector<ListedTrigger> rows;
  for (const auto& table :
       ListObjects(context, listed, NameSet::Relations, {Kind::Table})) {
    table.schema->view->ForEachIn(
      table.object->header.oid, NameSet::Triggers,
      [&](std::string_view, const catalog::ObjectPtr& trigger) {
        for (const auto event :
             trigger->As<catalog::TriggerDefinition>().events) {
          rows.push_back({{.schema = table.schema, .object = trigger.get()},
                          table.object,
                          event});
        }
      });
  }
  return {std::move(listed), std::move(rows)};
}

}  // namespace

TableFunction SdbTables() {
  return CatalogListing<kTableColumns, ListTables>("sdb_tables");
}

TableFunction SdbViews() {
  return CatalogListing<kViewColumns, ListViews>("sdb_views");
}

TableFunction SdbSequences() {
  return CatalogListing<kSequenceColumns,
                        ListLocal<NameSet::Relations, Kind::Sequence>>(
    "sdb_sequences");
}

TableFunction SdbIndexes() {
  return CatalogListing<kIndexColumns, ListIndexes>("sdb_indexes");
}

TableFunction SdbTriggers() {
  return CatalogListing<kTriggerColumns, ListTriggers>("sdb_triggers");
}

}  // namespace duckdb
