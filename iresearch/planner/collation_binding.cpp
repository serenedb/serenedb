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
#include <absl/strings/ascii.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/builtin.hpp"
#include "catalog/lookup.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/main/builtins.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/planner/expression/bound_case_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_lambda_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

using sdb::catalog::CollationDefinition;
using Expressions = std::vector<std::unique_ptr<Expression>>;

constexpr std::string_view kSchemaPrefix = "pg_catalog.";
constexpr std::string_view kElement = "x";

bool IsBinary(std::string_view collation) {
  return collation.empty() || collation == "binary" || collation == "c" ||
         collation == "posix" || collation == "default";
}

const CollationDefinition& FindCollation(ClientContext& context,
                                         std::string_view name) {
  const auto* object =
    sdb::catalog::Builtins::Get().Find(sdb::catalog::Kind::Collation, name);
  if (!object) {
    sdb::catalog::SessionLookup(context).Get(sdb::catalog::NameSet::Collations,
                                             {.name = Identifier{name}});
  }
  return object->As<CollationDefinition>();
}

std::vector<std::string> FunctionsOfText(ClientContext& context,
                                         const LogicalType& type,
                                         CollationType use) {
  std::string collation{StringType::GetCollation(type)};
  if (collation.empty()) {
    collation = Settings::Get<DefaultCollationSetting>(context);
    if (collation.empty()) {
      return {};
    }
  }
  absl::AsciiStrToLower(&collation);
  const auto text = absl::StripPrefix(collation, kSchemaPrefix);
  if (IsBinary(text)) {
    return {};
  }
  std::vector<const CollationDefinition*> parts;
  std::string_view last;
  for (const std::string_view name :
       absl::StrSplit(text, '.', absl::SkipEmpty())) {
    const auto& part = FindCollation(context, name);
    if (absl::c_linear_search(parts, &part)) {
      continue;
    }
    if (part.combinable) {
      parts.insert(parts.begin(), &part);
      continue;
    }
    if (!last.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_COLLATION_MISMATCH),
                      ERR_MSG("Cannot combine collation types \"", last,
                              "\" and \"", name, "\""));
    }
    last = name;
    parts.push_back(&part);
  }
  std::vector<std::string> functions;
  functions.reserve(parts.size());
  for (const auto* part : parts) {
    if (part->combinable || use != CollationType::COMBINABLE_COLLATIONS) {
      functions.push_back(part->function.GetName().GetIdentifierName());
    }
  }
  return functions;
}

std::vector<std::string> FunctionsOf(ClientContext& context,
                                     const LogicalType& type,
                                     CollationType use) {
  if (use == CollationType::DISTINCT_COLLATIONS &&
      type.id() != LogicalTypeId::VARCHAR &&
      type.id() != LogicalTypeId::VARIANT) {
    return {};
  }
  auto functions = [&] -> std::vector<std::string> {
    switch (type.id()) {
      case LogicalTypeId::VARCHAR:
        return FunctionsOfText(context, type, use);
      case LogicalTypeId::TIME_TZ:
        return {"timetz_byte_comparable"};
      case LogicalTypeId::BIT:
        return {"bitstring_byte_comparable"};
      case LogicalTypeId::INTERVAL:
        if (use == CollationType::SORT_KEY_COLLATIONS) {
          return {};
        }
        return {"normalized_interval"};
      case LogicalTypeId::VARIANT:
        return {"variant_comparator"};
      default:
        return {};
    }
  }();
  return functions.empty() ? GetInetCollationFunctions(context, type, use)
                           : std::move(functions);
}

template<typename... Arguments>
std::unique_ptr<Expression> Call(ClientContext& context, std::string_view name,
                                 Arguments&&... arguments) {
  Expressions list;
  list.reserve(sizeof...(arguments));
  (list.push_back(std::forward<Arguments>(arguments)), ...);
  return FunctionBinder{context}.BindScalarFunction(name, std::move(list));
}

std::unique_ptr<Expression> ElementLambda(std::unique_ptr<Expression> body) {
  auto lambda = std::make_unique<BoundLambdaExpression>(
    ExpressionType::LAMBDA, LogicalType::LAMBDA, std::move(body), 1);
  lambda->SetParameterNames({Identifier{kElement}});
  return lambda;
}

Expressions ExtractFields(ClientContext& context, const Expression& element,
                          const LogicalType& type) {
  Expressions values;
  values.reserve(StructType::GetChildCount(type));
  if (type.id() == LogicalTypeId::UNION) {
    values.push_back(Call(context, "union_tag", element.Copy()));
    for (idx_t i = 0; i < UnionType::GetMemberCount(type); ++i) {
      values.push_back(
        Call(context, "union_extract", element.Copy(),
             std::make_unique<BoundConstantExpression>(
               Value{UnionType::GetMemberName(type, i).GetIdentifierName()})));
    }
    return values;
  }
  const std::string_view function =
    type.id() == LogicalTypeId::TUPLE ? "struct_extract" : "struct_extract_at";
  for (idx_t i = 0; i < StructType::GetChildCount(type); ++i) {
    values.push_back(Call(context, function, element.Copy(),
                          std::make_unique<BoundConstantExpression>(
                            Value::BIGINT(static_cast<int64_t>(i + 1)))));
  }
  return values;
}

bool PushIntoStruct(ClientContext& context, std::unique_ptr<Expression>& source,
                    const LogicalType& type, CollationType use) {
  const auto element = std::make_unique<BoundReferenceExpression>(
    Identifier{kElement}, type, idx_t{0});
  const auto& fields = StructType::GetChildTypes(type);
  auto values = ExtractFields(context, *element, type);
  bool is_changed = false;
  for (size_t i = 0; i < fields.size(); ++i) {
    is_changed |= ExpressionBinder::PushCollation(context, values[i],
                                                  fields[i].second, use);
    values[i]->SetAlias(fields[i].first);
  }
  if (!is_changed) {
    return false;
  }
  auto value = FunctionBinder{context}.BindScalarFunction(
    type.id() == LogicalTypeId::STRUCT ? "struct_pack" : "row",
    std::move(values));
  auto is_null = std::make_unique<BoundOperatorExpression>(
    ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
  is_null->GetChildrenMutable().push_back(element->Copy());
  auto null_value =
    std::make_unique<BoundConstantExpression>(Value(value->GetReturnType()));
  auto alias = source->GetAlias();
  source = Call(context, "invoke",
                ElementLambda(std::make_unique<BoundCaseExpression>(
                  std::move(is_null), std::move(null_value), std::move(value))),
                std::move(source));
  source->SetAlias(std::move(alias));
  return true;
}

bool PushIntoList(ClientContext& context, std::unique_ptr<Expression>& source,
                  const LogicalType& type, CollationType use) {
  std::unique_ptr<Expression> element =
    std::make_unique<BoundReferenceExpression>(Identifier{kElement}, type,
                                               idx_t{0});
  if (!ExpressionBinder::PushCollation(context, element, type, use)) {
    return false;
  }
  if (source->GetReturnType().id() == LogicalTypeId::MAP) {
    source = Call(context, "map_entries", std::move(source));
  }
  source = Call(context, "list_transform", std::move(source),
                ElementLambda(std::move(element)));
  return true;
}

}  // namespace

bool ExpressionBinder::PushCollation(ClientContext& context,
                                     std::unique_ptr<Expression>& source,
                                     const LogicalType& type,
                                     CollationType use) {
  StackDepth::Check();
  if (!HasOwnOrder(type)) {
    const bool is_sort_key = use == CollationType::SORT_KEY_COLLATIONS;
    switch (type.id()) {
      case LogicalTypeId::STRUCT:
      case LogicalTypeId::TUPLE:
        return PushIntoStruct(context, source, type, use);
      case LogicalTypeId::UNION:
        return !is_sort_key && PushIntoStruct(context, source, type, use);
      case LogicalTypeId::LIST:
        return PushIntoList(context, source, ListType::GetChildType(type), use);
      case LogicalTypeId::MAP:
        return !is_sort_key &&
               PushIntoList(context, source, ListType::GetChildType(type), use);
      case LogicalTypeId::ARRAY:
        return PushIntoList(context, source, ArrayType::GetChildType(type),
                            use);
      default:
        break;
    }
  }
  const auto functions = FunctionsOf(context, type, use);
  for (const auto& function : functions) {
    auto alias = source->GetAlias();
    source = Call(context, function, std::move(source));
    source->SetAlias(std::move(alias));
  }
  return !functions.empty();
}

bool ExpressionBinder::HasOwnOrder(const LogicalType& type) {
  const auto oid = type.BaseOid();
  return oid != 0 && sdb::catalog::IsBuiltin(oid);
}

CollationType ExpressionBinder::ComparisonCollationType(ExpressionType type) {
  switch (type) {
    case ExpressionType::COMPARE_EQUAL:
    case ExpressionType::COMPARE_NOTEQUAL:
    case ExpressionType::COMPARE_DISTINCT_FROM:
    case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
      return CollationType::EQUALITY_COLLATIONS;
    default:
      return CollationType::ALL_COLLATIONS;
  }
}

void ExpressionBinder::TestCollation(ClientContext& context,
                                     std::string_view collation) {
  FunctionsOfText(context,
                  LogicalType::VARCHAR_COLLATION(std::string{collation}),
                  CollationType::ALL_COLLATIONS);
}

}  // namespace duckdb
