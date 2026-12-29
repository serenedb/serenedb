////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/planner/bind_helpers.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_join.h>

#include <vector>

#include "iresearch/runtime/config.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/table_function.hpp"
#include "server/parser/parser.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/result_modifier.hpp"
#include "server/planner/sort_order.hpp"

namespace duckdb {
namespace {

constexpr std::string_view TYPE_OPTIONS[] = {
  "auto_type_candidates", "column_types", "columns", "dtypes", "hive_type",
  "hive_types",           "types"};

LogicalType WithTypesForNames(const LogicalType& type, bool is_schema) {
  switch (type.id()) {
    case LogicalTypeId::VARCHAR:
      return is_schema ? type : LogicalType::TYPE();
    case LogicalTypeId::LIST:
      return LogicalType::LIST(
        WithTypesForNames(ListType::GetChildType(type), is_schema));
    case LogicalTypeId::MAP:
      return LogicalType::MAP(
        MapType::KeyType(type),
        WithTypesForNames(MapType::ValueType(type), is_schema));
    case LogicalTypeId::STRUCT: {
      auto fields = StructType::GetChildTypes(type);
      for (auto& [name, field] : fields) {
        if (!is_schema || name == "children") {
          field = WithTypesForNames(field, is_schema);
        } else if (name == "type" && field.id() == LogicalTypeId::VARCHAR) {
          field = LogicalType::TYPE();
        }
      }
      return LogicalType::STRUCT(std::move(fields));
    }
    default:
      return type;
  }
}

Value BindTypeNames(Binder& binder, const Value& value,
                    const LogicalType& target) {
  if (value.IsNull()) {
    return Value(target);
  }
  if (value.type() == target) {
    return value;
  }
  if (target.id() == LogicalTypeId::TYPE) {
    return Value::TYPE(binder.GetNamedType(StringValue::Get(value)));
  }
  std::vector<Value> children;
  if (target.id() == LogicalTypeId::STRUCT) {
    auto& fields = StructValue::GetChildren(value);
    children.reserve(fields.size());
    for (idx_t i = 0; i < fields.size(); i++) {
      children.push_back(
        BindTypeNames(binder, fields[i], StructType::GetChildType(target, i)));
    }
    return Value::STRUCT(target, std::move(children));
  }
  auto& child_type = ListType::GetChildType(target);
  auto& elements = ListValue::GetChildren(value);
  children.reserve(elements.size());
  for (auto& element : elements) {
    children.push_back(BindTypeNames(binder, element, child_type));
  }
  return target.id() == LogicalTypeId::MAP
           ? Value::MAP(child_type, std::move(children))
           : Value::LIST(child_type, std::move(children));
}

}  // namespace

void BindTypeNames(TableFunctionBindInput& input) {
  if (!input.binder) {
    return;
  }
  for (auto& [name, value] : input.named_parameters) {
    const bool is_schema = name == "schema";
    if (is_schema ||
        absl::c_linear_search(TYPE_OPTIONS, name.GetIdentifierName())) {
      value = BindTypeNames(*input.binder, value,
                            WithTypesForNames(value.type(), is_schema));
    }
  }
}

std::optional<LogicalType> TypeOfOption(ClientContext& context,
                                        const Value& value) {
  if (value.IsNull()) {
    return std::nullopt;
  }
  switch (value.type().id()) {
    case LogicalTypeId::TYPE:
      return TypeValue::GetType(value);
    case LogicalTypeId::VARCHAR:
      return Binder::CreateBinder(context)->GetNamedType(
        StringValue::Get(value));
    default:
      return std::nullopt;
  }
}

Value ConvertVectorToValue(std::vector<Value> set) {
  if (set.empty()) {
    return Value::LIST(LogicalType::BOOLEAN, std::move(set));
  }
  return Value::LIST(std::move(set));
}

void ParseColumnsParameter(ClientContext& context, const Value& value,
                           const std::string& function,
                           std::vector<Identifier>& names,
                           std::vector<LogicalType>& types) {
  auto& type = value.type();
  if (type.id() != LogicalTypeId::STRUCT) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(function,
              " \"columns\" requires a struct of column names and type names"));
  }
  auto& children = StructValue::GetChildren(value);
  for (idx_t i = 0; i < children.size(); i++) {
    auto& name = StructType::GetChildName(type, i);
    auto column_type = TypeOfOption(context, children[i]);
    if (!column_type) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(function,
                " requires a type specification as string for column \"",
                name.GetIdentifierName(), "\""));
    }
    names.emplace_back(name);
    types.push_back(std::move(*column_type));
  }
  if (names.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(function, " \"columns\" needs at least one column"));
  }
}

std::vector<idx_t> ParseColumnsOrdered(std::span<const Value> set,
                                       std::span<const Identifier> names,
                                       const Identifier& option_name) {
  if (set.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(SQLQuotedIdentifier::ToString(option_name),
                            " expects a column list or * as parameter"));
  }
  const NameIndex known{names};
  std::vector<idx_t> columns;
  columns.reserve(set.size());
  std::vector<bool> is_listed(names.size());
  for (const auto& value : set) {
    const auto written = value.ToString();
    const auto column = known.FindListed(written);
    if (!column) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG(SQLQuotedIdentifier::ToString(option_name),
                              " expected to find ", written,
                              ", but it was not found in the table"));
    }
    if (is_listed[column.position]) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
        ERR_MSG(SQLQuotedIdentifier::ToString(option_name),
                " does now allow duplicate columns (found: ", written, ")"));
    }
    is_listed[column.position] = true;
    columns.push_back(column.position);
  }
  return columns;
}

std::vector<idx_t> ParseColumnsOrdered(const Value& value,
                                       std::span<const Identifier> names,
                                       const Identifier& option_name) {
  std::vector<idx_t> result;

  // Only accept a list of arguments
  if (value.type().id() != LogicalTypeId::LIST) {
    // Support a single argument if it's '*'
    if (value.type().id() == LogicalTypeId::VARCHAR &&
        value.GetValue<std::string>() == "*") {
      result.resize(names.size(), 0);
      absl::c_iota(result, 0);
      return result;
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(SQLQuotedIdentifier::ToString(option_name),
                            " expects a column list or * as parameter"));
  }
  auto& children = ListValue::GetChildren(value);
  // accept '*' as single argument
  if (children.size() == 1 &&
      children[0].type().id() == LogicalTypeId::VARCHAR &&
      children[0].GetValue<std::string>() == "*") {
    result.resize(names.size(), 0);
    absl::c_iota(result, 0);
    return result;
  }
  return ParseColumnsOrdered(children, names, option_name);
}

std::vector<BoundOrderByNode> ParseOrderByColumns(
  Binder& binder, std::span<const Value> set,
  const BoundStatement& bound_statement) {
  auto orders =
    Parser(binder.context)
      .ParseOrderList(absl::StrJoin(set, ", ", ToStringFormatter()));

  auto child_binder = Binder::CreateBinder(binder.context, &binder);
  child_binder->bind_context.AddGenericBinding(
    binder.GenerateTableIndex(), "__copy_input", bound_statement.names,
    bound_statement.types);
  ExpressionBinder expression_binder(*child_binder, binder.context);
  std::vector<BoundOrderByNode> bound_orders;
  bound_orders.reserve(orders.size());
  for (auto& order : orders) {
    const auto type = ResolveOrder(binder.context, order.type);
    const auto null_order =
      ResolveNullOrder(binder.context, type, order.null_order);
    auto& bound = bound_orders.emplace_back(
      type, null_order, expression_binder.Bind(order.expression));
    ExpressionIterator::VisitExpressionClassMutable(
      bound.expression, ExpressionClass::BOUND_COLUMN_REF,
      [&](std::unique_ptr<Expression>& column) {
        const auto index = downCast<BoundColumnRefExpression>(*column)
                             .Binding()
                             .column_index.GetIndex();
        column = std::make_unique<BoundReferenceExpression>(
          bound_statement.names[index], column->GetReturnType(), index);
      });
  }
  return bound_orders;
}

}  // namespace duckdb
