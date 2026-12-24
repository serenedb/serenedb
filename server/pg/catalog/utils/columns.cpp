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

#include "pg/catalog/utils/columns.h"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <iresearch/catalog/catalog_entry/index_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/type_catalog_entry.hpp>
#include <iresearch/main/query_result.hpp>
#include <iresearch/parser/constraint.hpp>
#include <iresearch/parser/constraints/not_null_constraint.hpp>
#include <iresearch/parser/expression/cast_expression.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/parsed_expression_iterator.hpp>
#include <iresearch/pg/definition_text.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression_binder/index_binder.hpp>
#include <ranges>
#include <vector>

#include "catalog/base_catalog.h"
#include "catalog/dependency.h"
#include "catalog/entry/inverted_index.h"
#include "pg/catalog/utils/lookup.h"

using irs::pg::DefinitionText;

namespace sdb::pg {
namespace {

std::shared_ptr<duckdb::ViewColumnInfo> BoundColumns(
  duckdb::ClientContext& context, duckdb::ViewCatalogEntry& view) {
  if (auto columns = view.GetColumnInfo()) {
    return columns;
  }
  try {
    view.BindView(context);
  } catch (const std::exception&) {
  }
  return view.GetColumnInfo();
}

}  // namespace

std::shared_ptr<duckdb::ViewColumnInfo> ViewColumns(
  duckdb::ClientContext& context, duckdb::ViewCatalogEntry& view) {
  auto columns = BoundColumns(context, view);
  if (!columns || view.aliases.empty()) {
    return columns;
  }
  auto aliased = std::make_shared<duckdb::ViewColumnInfo>(*columns);
  for (size_t i = 0; i < aliased->names.size() && i < view.aliases.size();
       ++i) {
    aliased->names[i] = view.aliases[i];
  }
  duckdb::QueryResult::DeduplicateColumns(aliased->names);
  return aliased;
}

bool HasDefault(const duckdb::ColumnDefinition& column) {
  if (!column.HasDefaultValue()) {
    return false;
  }
  const auto* expression = &column.DefaultValue();
  while (expression->GetExpressionClass() == duckdb::ExpressionClass::CAST) {
    expression = &expression->Cast<duckdb::CastExpression>().Child();
  }
  return expression->GetExpressionClass() !=
           duckdb::ExpressionClass::CONSTANT ||
         !expression->Cast<duckdb::ConstantExpression>().GetLiteral().IsNull();
}

int16_t ViewAttnum(duckdb::ClientContext& context,
                   duckdb::ViewCatalogEntry& view,
                   const duckdb::Identifier& name) {
  const auto columns = ViewColumns(context, view);
  for (duckdb::idx_t i = 0; columns && i < columns->types.size(); ++i) {
    if (columns->names[i] == name) {
      return static_cast<int16_t>(i + 1);
    }
  }
  return 0;
}

std::vector<bool> NotNullColumns(const duckdb::TableCatalogEntry& table) {
  std::vector<bool> not_null(table.GetColumns().LogicalColumnCount());
  for (const auto& constraint : table.GetConstraints()) {
    if (constraint->type == duckdb::ConstraintType::NOT_NULL) {
      not_null[constraint->Cast<duckdb::NotNullConstraint>().index.index] =
        true;
    }
  }
  return not_null;
}

namespace {

template<typename T>
std::vector<T> MapIndexExpressions(const duckdb::IndexCatalogEntry& index,
                                   const auto& map) {
  std::vector<T> result;
  result.reserve(index.parsed_expressions.size());
  for (const bool included : {false, true}) {
    for (size_t i = 0; i < index.parsed_expressions.size(); ++i) {
      if (catalog::IsIncluded(index, i) == included) {
        result.emplace_back(map(*index.parsed_expressions[i]));
      }
    }
  }
  return result;
}

}  // namespace

const std::vector<std::unique_ptr<duckdb::Constraint>>* ConstraintsOf(
  const duckdb::CatalogEntry& owner) {
  if (owner.type == duckdb::CatalogType::TABLE_ENTRY) {
    return &owner.Cast<duckdb::TableCatalogEntry>().GetConstraints();
  }
  if (owner.type == duckdb::CatalogType::TYPE_ENTRY) {
    const auto& type = owner.Cast<duckdb::TypeCatalogEntry>();
    return type.domain_info ? &type.domain_info->constraints : nullptr;
  }
  return nullptr;
}

std::optional<OwnedConstraint> FindConstraint(const Session& session,
                                              uint64_t oid) {
  auto owner = ShownOwner(session, oid);
  const auto* constraints = owner ? ConstraintsOf(*owner) : nullptr;
  if (!constraints) {
    return std::nullopt;
  }
  const auto found = absl::c_find_if(
    *constraints, [&](const std::unique_ptr<duckdb::Constraint>& constraint) {
      return constraint->oid == oid && IsPgConstraint(constraint);
    });
  if (found == constraints->end()) {
    return std::nullopt;
  }
  return OwnedConstraint{*owner, **found};
}

std::vector<const duckdb::ParsedExpression*> IndexExpressions(
  const duckdb::IndexCatalogEntry& index) {
  return MapIndexExpressions<const duckdb::ParsedExpression*>(
    index,
    [](const duckdb::ParsedExpression& expression) { return &expression; });
}

std::vector<int16_t> IndexAttnums(duckdb::ClientContext& context,
                                  const duckdb::IndexCatalogEntry& index,
                                  duckdb::CatalogEntry& relation) {
  auto* view = relation.type == duckdb::CatalogType::VIEW_ENTRY
                 ? &relation.Cast<duckdb::ViewCatalogEntry>()
                 : nullptr;
  const auto columns = view ? BoundColumns(context, *view) : nullptr;
  const auto attnum = [&](const duckdb::Identifier& name) -> int16_t {
    if (!view) {
      const auto& table = relation.Cast<duckdb::TableCatalogEntry>();
      return table.ColumnExists(name) ? Attnum(table.GetColumn(name)) : 0;
    }
    if (!columns) {
      return 0;
    }
    const auto it = absl::c_find(columns->names, name);
    return it == columns->names.end()
             ? 0
             : static_cast<int16_t>(it - columns->names.begin() + 1);
  };
  return MapIndexExpressions<int16_t>(
    index, [&](const duckdb::ParsedExpression& expression) -> int16_t {
      if (expression.GetExpressionClass() !=
          duckdb::ExpressionClass::COLUMN_REF) {
        return 0;
      }
      const auto& reference = expression.Cast<duckdb::ColumnRefExpression>();
      const auto& names = reference.ColumnNames();
      return catalog::ColumnPart(relation, reference) + 1 == names.size()
               ? attnum(names.back())
               : 0;
    });
}

IndexColumn IndexColumnAt(const duckdb::CatalogEntry& relation,
                          const duckdb::ViewColumnInfo* columns,
                          int16_t attnum) {
  SDB_ASSERT(attnum != 0);
  const auto column = static_cast<duckdb::idx_t>(attnum - 1);
  if (relation.type == duckdb::CatalogType::VIEW_ENTRY) {
    return {columns->names[column].GetIdentifierName(), columns->types[column]};
  }
  const auto& definition = relation.Cast<duckdb::TableCatalogEntry>().GetColumn(
    duckdb::LogicalIndex{column});
  return {definition.Name().GetIdentifierName(), definition.Type()};
}

std::string IndexExpressionName(const duckdb::ParsedExpression& expression) {
  auto name = expression.GetColumnName();
  return name == duckdb::BaseExpression::ANONYMOUS_COLUMN_NAME ? "expr" : name;
}

duckdb::LogicalType IndexExpressionType(
  duckdb::ClientContext& context, duckdb::CatalogEntry& relation,
  const duckdb::ParsedExpression& expression) {
  std::vector<duckdb::Identifier> names;
  std::vector<duckdb::LogicalType> types;
  if (relation.type == duckdb::CatalogType::VIEW_ENTRY) {
    const auto columns =
      BoundColumns(context, relation.Cast<duckdb::ViewCatalogEntry>());
    if (!columns) {
      return duckdb::LogicalType::SQLNULL;
    }
    names = columns->names;
    types = columns->types;
  } else {
    const auto& columns =
      relation.Cast<duckdb::TableCatalogEntry>().GetColumns();
    names.reserve(columns.LogicalColumnCount());
    types.reserve(columns.LogicalColumnCount());
    for (const auto& column : columns.Logical()) {
      names.push_back(column.Name());
      types.push_back(column.Type());
    }
  }
  auto binder = duckdb::Binder::CreateBinder(context);
  binder->bind_context.AddGenericBinding(duckdb::TableIndex(0), relation.name,
                                         names, types);
  duckdb::IndexBinder index_binder(*binder, context);
  auto bound = expression.Copy();
  return index_binder.Bind(bound)->GetReturnType();
}

std::vector<int16_t> ExpressionAttnums(
  const duckdb::TableCatalogEntry& table,
  const duckdb::ParsedExpression& expression) {
  std::vector<int16_t> attnums;
  duckdb::ParsedExpressionIterator::VisitExpression<
    duckdb::ColumnRefExpression>(
    expression, [&](const duckdb::ColumnRefExpression& column) {
      const auto& name =
        column.ColumnNames()[catalog::ColumnPart(table, column)];
      if (!table.ColumnExists(name)) {
        return;
      }
      const auto attnum = Attnum(table.GetColumn(name));
      if (!absl::c_linear_search(attnums, attnum)) {
        attnums.emplace_back(attnum);
      }
    });
  return attnums;
}

std::string ExpressionText(const duckdb::CatalogEntry& relation,
                           const duckdb::ParsedExpression& expression) {
  auto copy = expression.Copy();
  duckdb::ParsedExpressionIterator::VisitExpressionMutable<
    duckdb::ColumnRefExpression>(*copy, [&](duckdb::ColumnRefExpression& ref) {
    const auto column = catalog::ColumnPart(relation, ref);
    auto& names = ref.ColumnNamesMutable();
    names.erase(names.begin(), names.begin() + column);
  });
  return DefinitionText(copy->ToString());
}

namespace {

class DomainValue final : public duckdb::ColumnRefExpression {
 public:
  using ColumnRefExpression::ColumnRefExpression;

  std::string ToString() const final { return "VALUE"; }
};

void PrintValueAsKeyword(
  std::unique_ptr<duckdb::ParsedExpression>& expression) {
  if (expression->GetExpressionClass() == duckdb::ExpressionClass::COLUMN_REF) {
    const auto& names =
      expression->Cast<duckdb::ColumnRefExpression>().ColumnNames();
    if (names.size() == 1 && names[0] == "value") {
      expression = std::make_unique<DomainValue>(names[0]);
    }
    return;
  }
  duckdb::ParsedExpressionIterator::EnumerateChildren(
    *expression, [](std::unique_ptr<duckdb::ParsedExpression>& child) {
      PrintValueAsKeyword(child);
    });
}

}  // namespace

std::string DomainCheckText(const duckdb::ParsedExpression& expression) {
  auto copy = expression.Copy();
  PrintValueAsKeyword(copy);
  return DefinitionText(copy->ToString());
}

const duckdb::TableCatalogEntry& TriggerTable(
  duckdb::CatalogTransaction transaction,
  const duckdb::TriggerCatalogEntry& trigger) {
  auto& owner = trigger.catalog.Cast<catalog::BaseCatalog>();
  auto entry = owner.LookupOid(transaction, owner.Oids().SetOwner(trigger.oid));
  SDB_ASSERT(entry && entry->type == duckdb::CatalogType::TABLE_ENTRY);
  return entry->Cast<duckdb::TableCatalogEntry>();
}

const duckdb::TableCatalogEntry& ReferencedTable(
  duckdb::CatalogTransaction transaction,
  const duckdb::TableCatalogEntry& table,
  const duckdb::ForeignKeyConstraint& fk) {
  if (fk.info.type == duckdb::ForeignKeyType::FK_TYPE_SELF_REFERENCE_TABLE) {
    return table;
  }
  auto entry = table.catalog.Cast<catalog::BaseCatalog>().LookupOid(
    transaction, catalog::ReferencedTableOid(table, fk));
  SDB_ASSERT(entry && entry->type == duckdb::CatalogType::TABLE_ENTRY);
  return entry->Cast<duckdb::TableCatalogEntry>();
}

SystemConcatText ConstraintName(const duckdb::TableCatalogEntry& table,
                                const duckdb::Constraint& constraint) {
  if (!constraint.constraint_name.empty() ||
      constraint.type != duckdb::ConstraintType::NOT_NULL) {
    return {{constraint.constraint_name}};
  }
  return {{table.name.GetIdentifierName(), "_",
           table.GetColumn(constraint.Cast<duckdb::NotNullConstraint>().index)
             .Name()
             .GetIdentifierName(),
           "_not_null"}};
}

std::vector<std::string> RelationAttributeNames(const Session& session,
                                                const Relation& relation) {
  if (relation.key) {
    return IndexAttributeNames(
      *relation.entry, nullptr,
      KeyAttnums(relation.entry->Cast<duckdb::TableCatalogEntry>().GetColumns(),
                 *relation.key),
      {});
  }
  std::vector<std::string> names;
  if (relation.entry->type == duckdb::CatalogType::TYPE_ENTRY) {
    const auto& type =
      relation.entry->Cast<duckdb::TypeCatalogEntry>().user_type;
    const bool tuple = type.id() == duckdb::LogicalTypeId::TUPLE;
    names.reserve(duckdb::StructType::GetChildCount(type));
    for (duckdb::idx_t i = 0; i < duckdb::StructType::GetChildCount(type);
         ++i) {
      names.emplace_back(
        tuple ? std::string{duckdb::TupleType::GetChildName(i)}
              : duckdb::StructType::GetChildName(type, i).GetIdentifierName());
    }
    return names;
  }
  const auto& index = relation.entry->Cast<duckdb::IndexCatalogEntry>();
  auto owner =
    index.GetRelation(index.catalog.GetCatalogTransaction(*session.context));
  SDB_ASSERT(owner);
  const auto columns =
    owner->type == duckdb::CatalogType::VIEW_ENTRY
      ? ViewColumns(*session.context, owner->Cast<duckdb::ViewCatalogEntry>())
      : nullptr;
  if (owner->type == duckdb::CatalogType::VIEW_ENTRY && !columns) {
    return names;
  }
  return IndexAttributeNames(*owner, columns.get(),
                             IndexAttnums(*session.context, index, *owner),
                             IndexExpressions(index));
}

std::optional<std::string_view> NextvalArgument(
  const duckdb::ParsedExpression& expression) {
  if (expression.GetExpressionClass() != duckdb::ExpressionClass::FUNCTION) {
    return std::nullopt;
  }
  const auto& function = expression.Cast<duckdb::FunctionExpression>();
  const auto& arguments = function.GetArguments();
  if (function.FunctionName() != std::string_view{"nextval"} ||
      arguments.size() != 1) {
    return std::nullopt;
  }
  const auto* argument = &arguments[0].GetExpression();
  while (argument->GetExpressionClass() == duckdb::ExpressionClass::CAST) {
    argument = &argument->Cast<duckdb::CastExpression>().Child();
  }
  if (argument->GetExpressionClass() != duckdb::ExpressionClass::CONSTANT) {
    return std::nullopt;
  }
  const auto& literal =
    argument->Cast<duckdb::ConstantExpression>().GetLiteral();
  if (literal.kind != duckdb::LiteralKind::STRING) {
    return std::nullopt;
  }
  return std::string_view{literal.text};
}

}  // namespace sdb::pg
