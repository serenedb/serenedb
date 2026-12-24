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

#include "iresearch/clickhouse/storage/clickhouse_schema_entry.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include "iresearch/clickhouse/clickhouse_scanner.hpp"
#include "iresearch/clickhouse/storage/clickhouse_catalog.hpp"
#include "iresearch/parser/column_definition.hpp"
#include "iresearch/parser/constraints/not_null_constraint.hpp"
#include "iresearch/parser/constraints/unique_constraint.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/parser/parsed_data/create_view_info.hpp"
#include "iresearch/parser/parsed_data/drop_info.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/planner/database_renamer.hpp"
#include "iresearch/planner/parsed_data/bound_create_table_info.hpp"
#include "iresearch/utils/containers/reserve.hpp"

namespace duckdb {
namespace {

std::string ConstantDefault(const ColumnDefinition& column) {
  if (!column.HasDefaultValue() ||
      column.DefaultValue().GetExpressionClass() != ExpressionClass::CONSTANT) {
    return {};
  }
  const auto value =
    column.DefaultValue().Cast<ConstantExpression>().GetLiteral().ToValue();
  if (value.IsNull()) {
    return {};
  }
  switch (value.type().id()) {
    case LogicalTypeId::DECIMAL:
      return value.ToString();
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::UUID:
      return ClickHouseStringLiteral(value.ToString());
    case LogicalTypeId::LIST:
    case LogicalTypeId::ARRAY:
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::MAP:
      return {};
    default:
      return ClickHouseValueLiteral(value);
  }
}

std::string Conflict(OnCreateConflict conflict, std::string_view kind) {
  return absl::StrCat(
    "CREATE ",
    conflict == OnCreateConflict::REPLACE_ON_CONFLICT ? "OR REPLACE " : "",
    kind,
    conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? " IF NOT EXISTS " : " ");
}

std::string CreateTableSql(std::string_view database, CreateTableInfo& info) {
  auto& columns = info.columns;
  std::vector<idx_t> not_null;
  std::vector<std::string> keys;
  for (const auto& constraint : info.constraints) {
    if (constraint->type == ConstraintType::NOT_NULL) {
      not_null.push_back(constraint->Cast<NotNullConstraint>().index.index);
    } else if (constraint->type == ConstraintType::UNIQUE) {
      const auto& unique = constraint->Cast<UniqueConstraint>();
      if (!unique.IsPrimaryKey()) {
        continue;
      }
      if (unique.HasIndex()) {
        keys.push_back(
          columns.GetColumn(unique.GetIndex()).Name().GetIdentifierName());
      } else {
        irs::containers::ReserveMore(keys, unique.GetColumnNames().size());
        for (const auto& name : unique.GetColumnNames()) {
          keys.push_back(name.GetIdentifierName());
        }
      }
    }
  }
  auto sql = absl::StrCat(
    Conflict(info.on_conflict, "TABLE"), ClickHouseQuoteIdentifier(database),
    ".", ClickHouseQuoteIdentifier(info.GetTableName().GetIdentifierName()),
    " (");
  for (idx_t i = 0; i < columns.LogicalColumnCount(); ++i) {
    const auto& column = columns.GetColumn(LogicalIndex{i});
    const auto& name = column.Name().GetIdentifierName();
    const bool nullable =
      !absl::c_linear_search(not_null, i) && !absl::c_linear_search(keys, name);
    absl::StrAppend(&sql, i == 0 ? "" : ", ", ClickHouseQuoteIdentifier(name),
                    " ", LogicalTypeToClickHouseType(column.Type(), nullable));
    if (const auto value = ConstantDefault(column); !value.empty()) {
      absl::StrAppend(&sql, " DEFAULT ", value);
    }
  }
  absl::StrAppend(&sql, ") ENGINE = MergeTree ORDER BY ");
  if (keys.empty()) {
    return absl::StrCat(sql, "tuple()");
  }
  for (size_t i = 0; i < keys.size(); ++i) {
    absl::StrAppend(&sql, i == 0 ? "(" : ", ",
                    ClickHouseQuoteIdentifier(keys[i]));
  }
  return absl::StrCat(sql, ")");
}

void AdaptToClickHouse(QueryNode& node, const Identifier& catalog);

void AdaptToClickHouse(std::unique_ptr<ParsedExpression>& expression,
                       const Identifier& catalog) {
  if (expression->GetExpressionClass() == ExpressionClass::SUBQUERY) {
    auto& subquery = expression->Cast<SubqueryExpression>();
    if (subquery.Subquery() && subquery.Subquery()->node) {
      AdaptToClickHouse(*subquery.Subquery()->node, catalog);
    }
  } else if (expression->GetExpressionClass() == ExpressionClass::FUNCTION) {
    auto& function = expression->Cast<FunctionExpression>();
    if (function.FunctionName() == "count_star" &&
        function.GetArguments().empty()) {
      function.SetFunctionName("count");
    }
  }
  ParsedExpressionIterator::EnumerateChildren(
    *expression, [&](std::unique_ptr<ParsedExpression>& child) {
      AdaptToClickHouse(child, catalog);
    });
}

void RequireOwnServer(const TableRef& ref, const Identifier& catalog) {
  if (ref.type != TableReferenceType::BASE_TABLE) {
    return;
  }
  const auto& name = ref.Cast<BaseTableRef>().GetQualifiedName();
  if (!name.Catalog().empty()) {
    throw BinderException(
      "cannot create a ClickHouse view whose query references table \"%s\" in "
      "a different catalog \"%s\": a ClickHouse view can only read tables in "
      "its own server (\"%s\")",
      name.Name().GetIdentifierName(), name.Catalog().GetIdentifierName(),
      catalog.GetIdentifierName());
  }
}

void AdaptToClickHouse(QueryNode& node, const Identifier& catalog) {
  ParsedExpressionIterator::EnumerateQueryNodeChildren(
    node,
    [&](std::unique_ptr<ParsedExpression>& child) {
      AdaptToClickHouse(child, catalog);
    },
    [&](TableRef& ref) { RequireOwnServer(ref, catalog); });
}

std::string CreateViewSql(const Identifier& catalog, std::string_view database,
                          CreateViewInfo& info) {
  auto query = info.query->Copy();
  auto& select = query->Cast<SelectStatement>();
  if (select.node) {
    DatabaseRenamer{catalog}.Rename(*select.node);
    AdaptToClickHouse(*select.node, catalog);
  }
  return absl::StrCat(
    Conflict(info.on_conflict, "VIEW"), ClickHouseQuoteIdentifier(database),
    ".", ClickHouseQuoteIdentifier(info.GetViewName().GetIdentifierName()),
    " AS ", select.ToString());
}

std::unique_ptr<ParsedExpression> ParseConstant(std::string_view text) {
  if (absl::StrContains(text, '\\')) {
    return nullptr;
  }
  try {
    auto expressions =
      Parser::GetBuiltinParser().ParseExpressionList(std::string{text});
    if (!expressions.empty() &&
        expressions[0]->GetExpressionClass() == ExpressionClass::CONSTANT) {
      return std::move(expressions[0]);
    }
  } catch (const std::exception&) {
  }
  return nullptr;
}

[[noreturn]] void ReadOnly(std::string_view what) {
  throw NotImplementedException(
    "ClickHouse databases are read-only: cannot create %s", std::string{what});
}

}  // namespace

ClickHouseSchemaEntry::ClickHouseSchemaEntry(Catalog& catalog,
                                             CreateSchemaInfo& info)
  : SchemaCatalogEntry{catalog, info},
    _database{info.GetQualifiedName().Schema().GetIdentifierName()} {}

void ClickHouseSchemaEntry::Run(optional_ptr<ClientContext> context,
                                std::string_view sql) {
  ClickHouseExecute(context, catalog.Cast<ClickHouseCatalog>().params,
                    {.op = "running DDL", .sql = sql});
}

void ClickHouseSchemaEntry::Retire(std::string_view name) {
  absl::MutexLock lock{&_mutex};
  if (auto it = _tables.find(std::string{name}); it != _tables.end()) {
    _retired.push_back(std::move(it->second));
    _tables.erase(it);
  }
}

ClickHouseTableEntry& ClickHouseSchemaEntry::Table(ClientContext& context,
                                                   std::string_view name) {
  absl::MutexLock lock{&_mutex};
  auto& entry = _tables[std::string{name}];
  if (entry) {
    return *entry;
  }
  Value setting;
  const bool blob =
    context.TryGetCurrentSetting("ch_binary_as_blob", setting) &&
    BooleanValue::Get(setting);
  CreateTableInfo info;
  info.SetSchema(Identifier{_database});
  info.SetName(Identifier{std::string{name}});
  ClickHouseColumns columns;
  std::vector<Identifier> keys;
  try {
    ReadClickHouse(
      context, catalog.Cast<ClickHouseCatalog>().params,
      "reading table columns",
      absl::StrCat("SELECT name, type, is_in_primary_key, default_kind, "
                   "default_expression FROM system.columns WHERE database = ",
                   ClickHouseStringLiteral(_database), " AND table = ",
                   ClickHouseStringLiteral(name), " ORDER BY position"),
      [&](DataChunk& chunk) {
        const auto* names = FlatVector::GetData<string_t>(chunk.data[0]);
        const auto* types = FlatVector::GetData<string_t>(chunk.data[1]);
        const auto* primary = FlatVector::GetData<uint8_t>(chunk.data[2]);
        const auto* kinds = FlatVector::GetData<string_t>(chunk.data[3]);
        const auto* defaults = FlatVector::GetData<string_t>(chunk.data[4]);
        for (idx_t row = 0; row < chunk.size(); ++row) {
          const auto type = types[row].AsView();
          columns.Add(std::string{names[row].AsView()}, std::string{type},
                      blob);
          ColumnDefinition column{Identifier{columns.names.back()},
                                  columns.types.back()};
          const auto kind = kinds[row].AsView();
          const auto sql = defaults[row].AsView();
          if (auto value = kind == "DEFAULT" ? ParseConstant(sql) : nullptr) {
            column.SetDefaultValue(std::move(value));
          } else if (!kind.empty() ||
                     (!absl::StartsWith(type, "Nullable(") &&
                      !absl::StartsWith(type, "LowCardinality(Nullable("))) {
            column.SetRemoteDefault(std::string{sql});
          }
          info.columns.AddColumn(std::move(column));
          if (primary[row] != 0) {
            keys.emplace_back(columns.names.back());
          }
        }
      });
  } catch (...) {
    _tables.erase(std::string{name});
    throw;
  }
  if (info.columns.LogicalColumnCount() == 0) {
    _tables.erase(std::string{name});
    throw CatalogException("ClickHouse table \"%s\".\"%s\" has no columns",
                           _database, std::string{name});
  }
  if (!keys.empty()) {
    info.constraints.push_back(
      std::make_unique<UniqueConstraint>(std::move(keys), true));
  }
  entry = std::make_unique<ClickHouseTableEntry>(catalog, *this, info,
                                                 std::move(columns));
  return *entry;
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::CreateTable(
  CatalogTransaction transaction, BoundCreateTableInfo& info) {
  auto& base = info.Base();
  Run(transaction.context, CreateTableSql(_database, base));
  const auto& name = base.GetTableName().GetIdentifierName();
  Retire(name);
  return &Table(*transaction.context, name);
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::CreateView(
  CatalogTransaction transaction, CreateViewInfo& info) {
  if (!info.query) {
    throw BinderException(
      "Cannot create a ClickHouse view from an empty SQL statement");
  }
  Run(transaction.context, CreateViewSql(catalog.GetName(), _database, info));
  const auto& name = info.GetViewName().GetIdentifierName();
  Retire(name);
  return &Table(*transaction.context, name);
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::CreateFunction(
  CatalogTransaction, CreateFunctionInfo&) {
  ReadOnly("function");
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::CreateIndex(
  CatalogTransaction, CreateIndexInfo&, TableCatalogEntry&) {
  ReadOnly("index");
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::CreateSequence(
  CatalogTransaction, CreateSequenceInfo&) {
  ReadOnly("sequence");
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::CreateTableFunction(
  CatalogTransaction, CreateTableFunctionInfo&) {
  ReadOnly("table function");
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::CreateCopyFunction(
  CatalogTransaction, CreateCopyFunctionInfo&) {
  ReadOnly("copy function");
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::CreatePragmaFunction(
  CatalogTransaction, CreatePragmaFunctionInfo&) {
  ReadOnly("pragma function");
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::CreateCollation(
  CatalogTransaction, CreateCollationInfo&) {
  ReadOnly("collation");
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::CreateType(CatalogTransaction,
                                                             CreateTypeInfo&) {
  ReadOnly("type");
}

void ClickHouseSchemaEntry::Alter(CatalogTransaction transaction,
                                  AlterInfo& info) {
  if (info.type != AlterType::ALTER_TABLE) {
    throw NotImplementedException("ClickHouse: only ALTER TABLE is supported");
  }
  auto& alter = info.Cast<AlterTableInfo>();
  const auto& name = alter.GetQualifiedName().Name().GetIdentifierName();
  const auto table = absl::StrCat(ClickHouseQuoteIdentifier(_database), ".",
                                  ClickHouseQuoteIdentifier(name));
  std::string sql;
  switch (alter.alter_table_type) {
    case AlterTableType::RENAME_TABLE:
      sql = absl::StrCat(
        "RENAME TABLE ", table, " TO ", ClickHouseQuoteIdentifier(_database),
        ".",
        ClickHouseQuoteIdentifier(
          alter.Cast<RenameTableInfo>().new_table_name.GetIdentifierName()));
      break;
    case AlterTableType::RENAME_COLUMN: {
      const auto& rename = alter.Cast<RenameColumnInfo>();
      sql = absl::StrCat(
        "ALTER TABLE ", table, " RENAME COLUMN ",
        ClickHouseQuoteIdentifier(rename.old_name.GetIdentifierName()), " TO ",
        ClickHouseQuoteIdentifier(rename.new_name.GetIdentifierName()));
      break;
    }
    case AlterTableType::ADD_COLUMN: {
      const auto& column = alter.Cast<AddColumnInfo>().new_column;
      sql = absl::StrCat(
        "ALTER TABLE ", table, " ADD COLUMN ",
        ClickHouseQuoteIdentifier(column.Name().GetIdentifierName()), " ",
        LogicalTypeToClickHouseType(column.Type(), true));
      break;
    }
    case AlterTableType::REMOVE_COLUMN:
      sql = absl::StrCat(
        "ALTER TABLE ", table, " DROP COLUMN ",
        ClickHouseQuoteIdentifier(
          alter.Cast<RemoveColumnInfo>().removed_column.GetIdentifierName()));
      break;
    default:
      throw NotImplementedException(
        "ClickHouse: unsupported ALTER TABLE operation");
  }
  Run(transaction.context, sql);
  Retire(name);
}

void ClickHouseSchemaEntry::ClearCache() {
  absl::MutexLock lock{&_mutex};
  irs::containers::ReserveMore(_retired, _tables.size());
  for (auto& [name, table] : _tables) {
    _retired.push_back(std::move(table));
  }
  _tables.clear();
}

void ClickHouseSchemaEntry::Scan(
  ClientContext& context, CatalogType type,
  const std::function<void(CatalogEntry&)>& callback) {
  if (type != CatalogType::TABLE_ENTRY) {
    return;
  }
  std::vector<std::string> names;
  ReadClickHouse(
    context, catalog.Cast<ClickHouseCatalog>().params, "listing tables",
    absl::StrCat("SELECT name FROM system.tables WHERE database = ",
                 ClickHouseStringLiteral(_database)),
    [&](DataChunk& chunk) {
      const auto* values = FlatVector::GetData<string_t>(chunk.data[0]);
      irs::containers::ReserveMore(names, chunk.size());
      for (idx_t row = 0; row < chunk.size(); ++row) {
        names.emplace_back(values[row].AsView());
      }
    });
  for (const auto& name : names) {
    try {
      callback(Table(context, name));
    } catch (const CatalogException&) {
    } catch (const NotImplementedException&) {
    }
  }
}

void ClickHouseSchemaEntry::Scan(CatalogType,
                                 const std::function<void(CatalogEntry&)>&) {
  throw NotImplementedException("Scan without context not supported");
}

void ClickHouseSchemaEntry::DropEntry(ClientContext& context, DropInfo& info) {
  if (info.type != CatalogType::TABLE_ENTRY &&
      info.type != CatalogType::VIEW_ENTRY) {
    throw NotImplementedException("ClickHouse: cannot drop entry of this type");
  }
  const auto& name = info.GetQualifiedName().Name().GetIdentifierName();
  Run(&context,
      absl::StrCat("DROP ",
                   info.type == CatalogType::VIEW_ENTRY ? "VIEW" : "TABLE",
                   " IF EXISTS ", ClickHouseQuoteIdentifier(_database), ".",
                   ClickHouseQuoteIdentifier(name)));
  Retire(name);
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::LookupEntry(
  CatalogTransaction transaction, const EntryLookupInfo& lookup_info) {
  if (lookup_info.GetCatalogType() != CatalogType::TABLE_ENTRY) {
    return nullptr;
  }
  try {
    return &Table(*transaction.context, lookup_info.GetEntryName());
  } catch (const CatalogException&) {
    return nullptr;
  }
}

}  // namespace duckdb
