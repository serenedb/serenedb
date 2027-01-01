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

#include "server/catalog/system/columns.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <optional>
#include <string>
#include <utility>

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"

using sdb::catalog::Object;
using sdb::catalog::Oid;

namespace sdb::pg {
namespace {

std::string Unused(std::string name, std::span<const std::string> names) {
  const auto base = name;
  for (size_t suffix = 1; absl::c_linear_search(names, name); ++suffix) {
    name = absl::StrCat(base, suffix);
  }
  return name;
}

template<typename Columns>
int16_t PositionOf(const Columns& columns, Oid column) {
  const auto it = absl::c_find_if(
    columns, [&](const auto& each) { return each.oid == column; });
  return column == 0 || it == columns.end()
           ? int16_t{0}
           : static_cast<int16_t>(it - columns.begin() + 1);
}

bool IsText(const duckdb::ParsedExpression& value) {
  return value.GetExpressionClass() == duckdb::ExpressionClass::CONSTANT &&
         irs::utils::downCast<duckdb::ConstantExpression>(value)
             .GetLiteral()
             .kind == duckdb::LiteralKind::STRING;
}

std::optional<std::string> TypedText(const catalog::Printer& printer,
                                     const duckdb::ParsedExpression& value,
                                     const duckdb::LogicalType& type) {
  if (IsText(value)) {
    return absl::StrCat(printer.Expression(value), "::", printer.SqlType(type));
  }
  if (value.GetExpressionClass() == duckdb::ExpressionClass::CAST) {
    const auto& cast = irs::utils::downCast<duckdb::CastExpression>(value);
    if (!cast.IsTryCast() && IsText(cast.Child())) {
      return absl::StrCat(printer.Expression(cast.Child()),
                          "::", printer.Expression(cast.TargetType()));
    }
  }
  return std::nullopt;
}

}  // namespace

int16_t AttnumOf(const catalog::TableDefinition& table, Oid column) {
  return PositionOf(table.columns, column);
}

int16_t AttnumOf(const Object& relation, Oid column) {
  const auto* table = relation.If<catalog::TableDefinition>();
  return table
           ? AttnumOf(*table, column)
           : PositionOf(relation.As<catalog::ViewDefinition>().columns, column);
}

std::vector<int16_t> AttnumsIn(const catalog::TableDefinition& table,
                               const duckdb::ParsedExpression& expression) {
  return std::ranges::to<std::vector>(
    AttnumsOf(table, catalog::ColumnsIn(table, expression)));
}

int16_t Attnums::Of(const catalog::TableDefinition& table, Oid column) {
  if (table.columns.size() <= kFew) {
    return PositionOf(table.columns, column);
  }
  constexpr auto kBefore = [](const Place& place, Oid oid) {
    return place.column < oid;
  };
  if (&table != _table) {
    _table = &table;
    _places.clear();
    irs::containers::ReserveMore(_places, table.columns.size());
    for (const auto& each : table.columns) {
      _places.emplace_back(each.oid, static_cast<int16_t>(_places.size() + 1));
    }
    absl::c_sort(_places, [](const Place& a, const Place& b) {
      return a.column < b.column;
    });
  }
  const auto it = absl::c_lower_bound(_places, column, kBefore);
  return it != _places.end() && it->column == column ? it->attnum : int16_t{0};
}

bool HasDefault(const catalog::Column& column) {
  if (column.content != catalog::Column::Content::Default ||
      column.identity != catalog::Column::Identity::None) {
    return false;
  }
  const auto* expression = column.value.get();
  while (expression->GetExpressionClass() == duckdb::ExpressionClass::CAST) {
    expression =
      &irs::utils::downCast<duckdb::CastExpression>(*expression).Child();
  }
  return expression->GetExpressionClass() !=
           duckdb::ExpressionClass::CONSTANT ||
         !irs::utils::downCast<duckdb::ConstantExpression>(*expression)
            .GetLiteral()
            .IsNull();
}

std::string DefaultText(const catalog::Printer& printer,
                        const catalog::Column& column) {
  const auto& value = *column.value;
  if (!column.IsGenerated()) {
    if (auto text = TypedText(printer, value, column.type)) {
      return *std::move(text);
    }
    if (value.GetExpressionClass() == duckdb::ExpressionClass::FUNCTION) {
      const auto& call =
        irs::utils::downCast<duckdb::FunctionExpression>(value);
      const auto& arguments = call.GetArguments();
      if (call.FunctionName() == std::string_view{"nextval"} &&
          arguments.size() == 1) {
        if (const auto sequence =
              TypedText(printer, arguments.front().GetExpression(),
                        irs::pg::REGCLASS())) {
          return absl::StrCat("nextval(", *sequence, ")");
        }
      }
    }
  }
  return printer.Expression(value);
}

std::vector<IndexElement> IndexElements(const catalog::IndexDefinition& index) {
  std::vector<IndexElement> elements;
  elements.reserve(index.keys.size() + index.included.size());
  for (const auto& key : index.keys) {
    elements.emplace_back(key.column, key.expression.get());
  }
  for (const auto& column : index.included) {
    elements.emplace_back(column.column, column.expression.get());
  }
  return elements;
}

std::vector<int16_t> IndexAttnums(const Object& index, const Object& relation) {
  const auto& definition = index.As<catalog::IndexDefinition>();
  std::vector<int16_t> attnums;
  attnums.reserve(definition.keys.size() + definition.included.size());
  for (const auto& element : IndexElements(definition)) {
    attnums.push_back(AttnumOf(relation, element.column));
  }
  return attnums;
}

std::vector<std::string> IndexAttributeNames(const catalog::CatalogView& view,
                                             const Object& index) {
  const auto& definition = index.As<catalog::IndexDefinition>();
  const auto count = definition.keys.size() + definition.included.size();
  const catalog::Printer printer{view, view.PlaceOf(index)};
  std::vector<std::string> names;
  names.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    names.push_back(Unused(printer.IndexAttributeName(index, i), names));
  }
  return names;
}

std::vector<std::string> KeyAttributeNames(const Object& table,
                                           const catalog::Constraint& key) {
  const auto& definition = table.As<catalog::TableDefinition>();
  std::vector<std::string> names;
  names.reserve(key.columns.size());
  for (const auto column : key.columns) {
    names.push_back(catalog::ColumnOf(definition, column)->name);
  }
  return names;
}

std::vector<Attribute> ComputedAttributes(const Session& session,
                                          const Relation& relation) {
  using catalog::Kind;
  std::vector<Attribute> attributes;
  const auto add = [&](auto&& names) {
    attributes.reserve(std::size(names));
    for (auto& name : names) {
      attributes.emplace_back(std::string{std::move(name)});
    }
  };
  const auto& object = *relation.object;
  if (relation.key) {
    add(KeyAttributeNames(object, *relation.key));
    return attributes;
  }
  switch (object.header.kind) {
    case Kind::Sequence:
      add(kSequenceColumns);
      break;
    case Kind::Index:
      add(IndexAttributeNames(session.View(), object));
      break;
    case Kind::Type: {
      const auto& type = object.As<catalog::TypeDefinition>().type;
      const bool tuple = type.id() == duckdb::LogicalTypeId::TUPLE;
      const auto& fields = duckdb::StructType::GetChildTypes(type);
      attributes.reserve(fields.size());
      for (size_t i = 0; i < fields.size(); ++i) {
        attributes.emplace_back(
          tuple ? std::string{duckdb::TupleType::GetChildName(i)}
                : fields[i].first.GetIdentifierName());
      }
      break;
    }
    default:
      SDB_ASSERT(false);
      break;
  }
  return attributes;
}

std::optional<Oid> FindAttribute(const Session& session,
                                 const Relation& relation,
                                 const AttributeKey& key) {
  return WithAttributes(
    session, relation, [&](const auto& columns) -> std::optional<Oid> {
      if (const auto* number = std::get_if<int32_t>(&key)) {
        return *number >= 1 && static_cast<size_t>(*number) <= columns.size()
                 ? std::optional{columns[*number - 1].oid}
                 : std::nullopt;
      }
      const auto it = absl::c_find_if(columns, [&](const auto& column) {
        return column.name == std::get<std::string_view>(key);
      });
      return it == columns.end() ? std::nullopt : std::optional{it->oid};
    });
}

std::optional<std::string> AttributeName(const Session& session,
                                         const Relation& relation,
                                         int32_t attnum) {
  return WithAttributes(
    session, relation, [&](const auto& columns) -> std::optional<std::string> {
      return attnum >= 1 && static_cast<size_t>(attnum) <= columns.size()
               ? std::optional<std::string>{columns[attnum - 1].name}
               : std::nullopt;
    });
}

const catalog::Constraint* FindConstraint(const catalog::TableDefinition& table,
                                          Oid oid) {
  const auto it = absl::c_find_if(
    table.constraints,
    [&](const catalog::Constraint& each) { return each.oid == oid; });
  return it == table.constraints.end() ? nullptr : &*it;
}

std::optional<std::string_view> DomainConstraintName(
  const catalog::TypeDefinition& type, Oid oid) {
  if (!type.domain || oid == 0) {
    return std::nullopt;
  }
  const auto& domain = *type.domain;
  if (domain.not_null_oid == oid) {
    return domain.not_null_name;
  }
  const auto it = absl::c_find_if(
    domain.checks,
    [&](const catalog::DomainCheck& each) { return each.oid == oid; });
  return it == domain.checks.end() ? std::nullopt
                                   : std::optional<std::string_view>{it->name};
}

}  // namespace sdb::pg
