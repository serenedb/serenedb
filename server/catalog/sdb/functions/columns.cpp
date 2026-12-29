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

#include <magic_enum/magic_enum.hpp>
#include <span>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/decimal.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/sdb/functions/system_functions.hpp"
#include "server/catalog/system/listing.hpp"
#include "server/planner/relation/plan.hpp"

namespace duckdb {
namespace {

namespace catalog = sdb::catalog;

using catalog::Kind;
using catalog::NameSet;
using catalog::RemoteKind;

struct ListedColumn {
  const ListedSchema* schema = nullptr;
  const catalog::Object* object = nullptr;
  const catalog::RemoteObject* remote = nullptr;
  const catalog::Column* definition = nullptr;
  const sdb::connector::RelationColumn* column = nullptr;
  uint32_t index = 0;
};

class ListedColumns {
 public:
  ListedColumns(ListedCatalog catalog, std::vector<ListedObject> relations)
    : _catalog{std::move(catalog)}, _relations{std::move(relations)} {}

  const ListedColumn* Next(ClientContext& context) {
    for (; _relation < _relations.size(); ++_relation, _column = 0) {
      const auto& relation = _relations[_relation];
      if (_column == 0) {
        Open(context, relation);
      }
      if (_column < _columns.size()) {
        const auto index = _column++;
        _row = {
          .schema = relation.schema,
          .object = relation.object,
          .remote = relation.remote.get(),
          .definition = _definitions.empty() ? nullptr : &_definitions[index],
          .column = &_columns[index],
          .index = index,
        };
        return &_row;
      }
    }
    return nullptr;
  }

  double Progress() const {
    return _relations.empty() ? 100.0
                              : 100.0 * static_cast<double>(_relation) /
                                  static_cast<double>(_relations.size());
  }

 private:
  void Open(ClientContext& context, const ListedObject& relation) {
    _columns.clear();
    _definitions = {};
    try {
      _columns = sdb::connector::ColumnsOf(context, RelationOf(relation));
    } catch (const InterruptException&) {
      throw;
    } catch (const std::exception&) {
      return;
    }
    if (const auto* table = relation.object
                              ? relation.object->If<catalog::TableDefinition>()
                              : nullptr) {
      _definitions = table->columns;
    }
  }

  ListedCatalog _catalog;
  std::vector<ListedObject> _relations;
  std::vector<sdb::connector::RelationColumn> _columns;
  std::span<const catalog::Column> _definitions;
  ListedColumn _row;
  size_t _relation = 0;
  uint32_t _column = 0;
};

struct NumericDetails {
  std::optional<int32_t> precision;
  std::optional<int32_t> radix;
  std::optional<int32_t> scale;
};

NumericDetails NumericDetailsOf(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::DECIMAL:
      return {DecimalType::GetWidth(type), 10, DecimalType::GetScale(type)};
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::UHUGEINT:
      return {128, 2, 0};
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::UBIGINT:
      return {64, 2, 0};
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::UINTEGER:
      return {32, 2, 0};
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::USMALLINT:
      return {16, 2, 0};
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::UTINYINT:
      return {8, 2, 0};
    case LogicalTypeId::FLOAT:
      return {24, 2, 0};
    case LogicalTypeId::DOUBLE:
      return {53, 2, 0};
    default:
      return {};
  }
}

std::optional<std::string> TextOfValue(const ListedColumn& row,
                                       bool generated) {
  if (row.remote) {
    const auto& column = row.remote->columns[row.index];
    return column.generated != generated || column.default_text.empty()
             ? std::nullopt
             : std::optional{column.default_text};
  }
  if (!row.definition || !row.definition->value ||
      row.definition->IsGenerated() != generated) {
    return std::nullopt;
  }
  return PrinterOf(*row.schema, *row.object).Expression(*row.definition->value);
}

constexpr std::tuple kColumnColumns{
  Col{"database_name", listed::kDatabaseName},
  Col{"database_oid", listed::kDatabaseOid},
  Col{"schema_name", listed::kSchemaName},
  Col{"schema_oid", listed::kSchemaOid},
  Col{"table_name", listed::kName},
  Col{"table_oid", listed::kOid},
  Col{"column_name", [](const auto& row) { return row.column->name; }},
  Col{"column_index",
      [](const auto& row) { return static_cast<int32_t>(row.index + 1); }},
  Col{"comment",
      [](const auto& row) {
        return row.remote ? NonEmptyText(row.remote->columns[row.index].comment)
                          : CommentOfPart(*row.object, row.column->oid);
      }},
  Col{"internal", listed::kInternal},
  Col{"column_default",
      [](const auto& row) { return TextOfValue(row, false); }},
  Col{"is_nullable", [](const auto& row) { return !row.column->not_null; }},
  Col{"data_type",
      [](const auto& row) { return row.column->type->ToString(); }},
  Col{"data_type_id",
      [](const auto& row) {
        return static_cast<int64_t>(row.column->type->id());
      }},
  Col{"character_maximum_length",
      [](const auto&) { return std::optional<int32_t>{}; }},
  Col{"numeric_precision",
      [](const auto& row) {
        return NumericDetailsOf(*row.column->type).precision;
      }},
  Col{
    "numeric_precision_radix",
    [](const auto& row) { return NumericDetailsOf(*row.column->type).radix; }},
  Col{
    "numeric_scale",
    [](const auto& row) { return NumericDetailsOf(*row.column->type).scale; }},
  Col{"is_generated", [](const auto& row) { return row.column->generated; }},
  Col{"generation_expression",
      [](const auto& row) { return TextOfValue(row, true); }},
};

ListedColumns ListColumns(ClientContext& context,
                          TableFunctionInitInput& input) {
  auto listed = ListCatalog(context, input);
  auto relations = ListObjects(context, listed, NameSet::Relations,
                               {Kind::Table, Kind::View, Kind::SystemTable},
                               {RemoteKind::Table, RemoteKind::View});
  return {std::move(listed), std::move(relations)};
}

struct ListedConstraint : ListedObject {
  const catalog::Constraint* constraint = nullptr;
  uint64_t index = 0;
};

using ConstraintType = catalog::Constraint::Type;

std::vector<std::string_view> NamesOfColumns(
  const catalog::Object& table, std::span<const catalog::Oid> oids) {
  const auto& definition = table.As<catalog::TableDefinition>();
  std::vector<std::string_view> names;
  names.reserve(oids.size());
  for (const auto oid : oids) {
    names.push_back(catalog::ColumnOf(definition, oid)->name);
  }
  return names;
}

std::vector<catalog::Oid> ColumnsOf(const ListedConstraint& row) {
  const auto& constraint = *row.constraint;
  return constraint.check
           ? catalog::ColumnsIn(row.object->As<catalog::TableDefinition>(),
                                *constraint.check)
           : constraint.columns;
}

std::vector<uint64_t> PlacesOfColumns(const ListedConstraint& row) {
  const auto& definition = row.object->As<catalog::TableDefinition>();
  const auto columns = ColumnsOf(row);
  std::vector<uint64_t> places;
  places.reserve(columns.size());
  for (const auto oid : columns) {
    places.push_back(catalog::ColumnOf(definition, oid) -
                     definition.columns.data());
  }
  return places;
}

const catalog::Object* ReferencedOf(const ListedConstraint& row) {
  const auto oid = row.constraint->referenced_table;
  return oid ? &row.schema->view->Get(oid) : nullptr;
}

constexpr std::tuple kConstraintColumns{
  Col{"database_name", listed::kDatabaseName},
  Col{"database_oid", listed::kDatabaseOid},
  Col{"schema_name", listed::kSchemaName},
  Col{"schema_oid", listed::kSchemaOid},
  Col{"table_name", listed::kName},
  Col{"table_oid", listed::kOid},
  Col{"constraint_index", &ListedConstraint::index},
  Col{"constraint_type",
      [](const auto& row) -> std::string_view {
        switch (row.constraint->type) {
          case ConstraintType::NotNull:
            return "NOT NULL";
          case ConstraintType::Check:
            return "CHECK";
          case ConstraintType::Unique:
            return "UNIQUE";
          case ConstraintType::Primary:
            return "PRIMARY KEY";
          case ConstraintType::Foreign:
            return "FOREIGN KEY";
        }
      }},
  Col{"constraint_text",
      [](const auto& row) {
        return PrinterOf(*row.schema, *row.object)
          .ConstraintOf(*row.object, *row.constraint);
      }},
  Col{"expression",
      [](const auto& row) {
        return row.constraint->check
                 ? std::optional{PrinterOf(*row.schema, *row.object)
                                   .Expression(*row.constraint->check)}
                 : std::nullopt;
      }},
  Col{"constraint_column_indexes", PlacesOfColumns},
  Col{"constraint_column_names",
      [](const auto& row) {
        return NamesOfColumns(*row.object, ColumnsOf(row));
      }},
  Col{"constraint_name",
      [](const auto& row) -> const auto& { return row.constraint->name; }},
  Col{"referenced_table",
      [](const auto& row) {
        const auto* referenced = ReferencedOf(row);
        return referenced ? &referenced->header.name : nullptr;
      }},
  Col{"referenced_column_names",
      [](const auto& row) {
        const auto* referenced = ReferencedOf(row);
        return referenced ? NamesOfColumns(*referenced,
                                           row.constraint->referenced_columns)
                          : std::vector<std::string_view>{};
      }},
  Col{"constraint_check_mode",
      [](const auto& row) {
        return magic_enum::enum_name(row.constraint->check_mode);
      }},
};

CatalogRows<ListedConstraint> ListConstraints(ClientContext& context,
                                              TableFunctionInitInput& input) {
  auto listed = ListCatalog(context, input);
  std::vector<ListedConstraint> rows;
  for (const auto& table :
       ListObjects(context, listed, NameSet::Relations, {Kind::Table})) {
    for (const auto& constraint :
         table.object->As<catalog::TableDefinition>().constraints) {
      rows.push_back({table, &constraint, rows.size()});
    }
  }
  return {std::move(listed), std::move(rows)};
}

}  // namespace

TableFunction SdbColumns() {
  return CatalogListing<kColumnColumns, ListColumns>("sdb_columns");
}

TableFunction SdbConstraints() {
  return CatalogListing<kConstraintColumns, ListConstraints>("sdb_constraints");
}

}  // namespace duckdb
