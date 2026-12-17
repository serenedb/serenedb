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

#include "connector/functions/ts_query_codec.h"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <charconv>
#include <cmath>
#include <exception>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/logical_type_info.hpp>
#include <iresearch/common/number_text.hpp>
#include <iresearch/common/vector/unified_vector_format.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/expression/cast_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/expression/operator_expression.hpp>
#include <iresearch/parser/expression/type_expression.hpp>
#include <iresearch/parser/keyword_helper.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/expression_binder/constant_binder.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/search/filters/phrase_filter.hpp>
#include <iresearch/search/scorers/unscored.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <limits>
#include <span>

#include "connector/functions/search.h"
#include "connector/functions/ts_common.hpp"

namespace sdb::connector {

bool TryCastExactInt64(const duckdb::Value& v, duckdb::Value& out) {
  if (v.IsNull() || !v.type().IsNumeric()) {
    return false;
  }
  auto cast = v.DefaultTryCastAs(duckdb::LogicalType::BIGINT,
                                 /*error_message=*/nullptr, /*strict=*/true);
  if (!cast) {
    return false;
  }
  out = std::move(*cast);
  const auto back = out.DefaultTryCastAs(v.type());
  return back && duckdb::Value::NotDistinctFrom(*back, v);
}

uint16_t CheckedSlop(int64_t value) {
  SDB_ASSERT(value >= 0);
  if (value > irs::ByPhraseOptions::kMaxSlop) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("::slop too large: ", value, " (at most ",
                            irs::ByPhraseOptions::kMaxSlop, ")"));
  }
  return static_cast<uint16_t>(value);
}

namespace {

constexpr size_t kMaxStructuredNodes = 4096;
constexpr size_t kMaxStructuredDepth = 64;
constexpr size_t kMaxTSQueryStructuredTextSize = 64 * 1024;

std::optional<std::string> RenderTSQueryExpression(
  duckdb::ClientContext& context, const duckdb::Expression& expr);
std::optional<std::string> RenderTSQueryCall(
  duckdb::ClientContext& context, const duckdb::BoundFunctionExpression& call);

bool IsTSQueryFamilyTypeName(std::string_view name) {
  return absl::EqualsIgnoreCase(name, kTSQueryTypeName) ||
         absl::EqualsIgnoreCase(name, kTokenizerTypeName) ||
         absl::EqualsIgnoreCase(name, kBoostTypeName) ||
         absl::EqualsIgnoreCase(name, kSlopTypeName) ||
         absl::EqualsIgnoreCase(name, kScoreTypeName) ||
         absl::EqualsIgnoreCase(name, kMergeTypeName) ||
         absl::EqualsIgnoreCase(name, kMinMatchTypeName);
}

bool IsNumericTypeId(duckdb::LogicalTypeId id) {
  switch (id) {
    case duckdb::LogicalTypeId::TINYINT:
    case duckdb::LogicalTypeId::SMALLINT:
    case duckdb::LogicalTypeId::INTEGER:
    case duckdb::LogicalTypeId::BIGINT:
    case duckdb::LogicalTypeId::UTINYINT:
    case duckdb::LogicalTypeId::USMALLINT:
    case duckdb::LogicalTypeId::UINTEGER:
    case duckdb::LogicalTypeId::UBIGINT:
    case duckdb::LogicalTypeId::FLOAT:
    case duckdb::LogicalTypeId::DOUBLE:
    case duckdb::LogicalTypeId::DECIMAL:
      return true;
    default:
      return false;
  }
}

bool IsWhitelistedTypeName(std::string_view name) {
  return IsTSQueryFamilyTypeName(name) ||
         IsNumericTypeId(duckdb::TransformStringToLogicalTypeId(name));
}

bool IsWhitelistedCastType(const duckdb::TypeExpression& type_expr) {
  if (!type_expr.GetSchema().empty() || !type_expr.GetCatalog().empty()) {
    return false;
  }
  if (!IsWhitelistedTypeName(type_expr.GetTypeName().GetIdentifierName())) {
    return false;
  }
  return absl::c_all_of(type_expr.GetChildren(), [](const auto& mod) {
    return mod &&
           mod->GetExpressionClass() == duckdb::ExpressionClass::CONSTANT;
  });
}

bool WhitelistWalk(const duckdb::ParsedExpression& expr, size_t depth,
                   size_t& nodes) {
  if (depth > kMaxStructuredDepth || ++nodes > kMaxStructuredNodes) {
    return false;
  }
  switch (expr.GetExpressionClass()) {
    case duckdb::ExpressionClass::CONSTANT:
      return true;
    case duckdb::ExpressionClass::FUNCTION: {
      const auto& func = expr.Cast<duckdb::FunctionExpression>();
      if (func.Distinct() || func.Filter() ||
          (func.OrderBy() && !func.OrderBy()->orders.empty()) ||
          func.ExportState() || !func.GetQualifiedName().Schema().empty() ||
          !func.GetQualifiedName().Catalog().empty()) {
        return false;
      }
      auto name = func.FunctionName().GetIdentifierName();
      absl::AsciiStrToLower(&name);
      const auto op = ClassifyTSQueryFunction(name);
      if (name != "list_value" && name != "-" && name != "+" &&
          op == TSQueryOp::Unknown) {
        return false;
      }
      return absl::c_all_of(func.GetArguments(), [&](const auto& arg) {
        return WhitelistWalk(arg.GetExpression(), depth + 1, nodes);
      });
    }
    case duckdb::ExpressionClass::CAST: {
      const auto& cast = expr.Cast<duckdb::CastExpression>();
      if (cast.IsTryCast() || !IsWhitelistedCastType(cast.TargetType())) {
        return false;
      }
      return WhitelistWalk(cast.Child(), depth + 1, nodes);
    }
    case duckdb::ExpressionClass::OPERATOR: {
      const auto& op = expr.Cast<duckdb::OperatorExpression>();
      if (op.GetExpressionType() != duckdb::ExpressionType::ARRAY_CONSTRUCTOR) {
        return false;
      }
      return absl::c_all_of(op.GetChildren(), [&](const auto& child) {
        return child && WhitelistWalk(*child, depth + 1, nodes);
      });
    }
    default:
      return false;
  }
}

std::unique_ptr<duckdb::ParsedExpression> ParseWhitelisted(
  std::string_view text) {
  if (text.size() > kMaxTSQueryStructuredTextSize ||
      text.find_first_of("(:'[+-") == std::string_view::npos) {
    return nullptr;
  }
  try {
    auto exprs = duckdb::Parser::GetBuiltinParser().ParseExpressionList(text);
    if (exprs.size() != 1 || !exprs[0]) {
      return nullptr;
    }
    const auto root_class = exprs[0]->GetExpressionClass();
    if (root_class != duckdb::ExpressionClass::FUNCTION &&
        root_class != duckdb::ExpressionClass::CAST) {
      return nullptr;
    }
    size_t nodes = 0;
    if (!WhitelistWalk(*exprs[0], 0, nodes)) {
      return nullptr;
    }
    return std::move(exprs[0]);
  } catch (const std::exception&) {
    return nullptr;
  }
}

bool IsStructuredText(std::string_view text) {
  return ParseWhitelisted(text) != nullptr;
}

bool IsTSQueryishType(const duckdb::LogicalType& type) {
  if (IsTSQueryStructType(type)) {
    return true;
  }
  if (type.id() == duckdb::LogicalTypeId::LIST) {
    return IsTSQueryStructType(duckdb::ListType::GetChildType(type));
  }
  if (type.id() == duckdb::LogicalTypeId::ARRAY) {
    return IsTSQueryStructType(duckdb::ArrayType::GetChildType(type));
  }
  return false;
}

bool IsRenderableValueType(const duckdb::LogicalType& type) {
  if (IsNumericTypeId(type.id())) {
    return true;
  }
  switch (type.id()) {
    case duckdb::LogicalTypeId::BOOLEAN:
    case duckdb::LogicalTypeId::VARCHAR:
      return true;
    case duckdb::LogicalTypeId::LIST:
      return IsRenderableValueType(duckdb::ListType::GetChildType(type));
    case duckdb::LogicalTypeId::ARRAY:
      return IsRenderableValueType(duckdb::ArrayType::GetChildType(type));
    default:
      return false;
  }
}

std::optional<std::string> RenderPlainValue(const duckdb::Value& value) {
  if (value.IsNull()) {
    return "NULL";
  }
  if (!IsRenderableValueType(value.type())) {
    return std::nullopt;
  }
  const auto type_id = value.type().id();
  if (type_id == duckdb::LogicalTypeId::FLOAT) {
    return absl::StrCat("'", value.ToString(), "'::REAL");
  }
  if (type_id == duckdb::LogicalTypeId::DOUBLE) {
    return absl::StrCat("'", value.ToString(), "'::DOUBLE");
  }
  if (type_id != duckdb::LogicalTypeId::LIST &&
      type_id != duckdb::LogicalTypeId::ARRAY) {
    return value.ToSQLString();
  }
  std::string out = "[";
  for (const auto& child : ListOrArrayChildren(value)) {
    if (out.size() > 1) {
      out += ", ";
    }
    auto rendered = RenderPlainValue(child);
    if (!rendered) {
      return std::nullopt;
    }
    out += *rendered;
  }
  out += "]";
  return out;
}

auto AppendTo(std::string& out) {
  return [&out](std::string_view text) { out.append(text); };
}

void WriteQuotedSQL(TSQueryTextWrite write, std::string_view text) {
  write("'");
  for (auto pos = text.find('\''); pos != std::string_view::npos;
       pos = text.find('\'')) {
    write(text.substr(0, pos + 1));
    write("'");
    text.remove_prefix(pos + 1);
  }
  write(text);
  write("'");
}

bool IsChr0(std::string_view text) {
  return text.size() == 1 && text[0] == '\0';
}

void WriteVarcharSQL(TSQueryTextWrite write, std::string_view text) {
  if (IsChr0(text)) {
    write("chr(0)");
    return;
  }
  WriteQuotedSQL(write, text);
}

void WriteDoubleSQL(TSQueryTextWrite write, double value) {
  if (!std::isfinite(value) || (value == 0 && std::signbit(value))) {
    write(duckdb::Value::DOUBLE(value).ToSQLString());
    return;
  }
  char buffer[duckdb::NumberText::SLACK];
  const auto* end =
    duckdb::NumberText::WriteFloat<duckdb::NumberText::DuckDB>(value, buffer);
  write({buffer, static_cast<size_t>(end - buffer)});
}

template<typename T>
void WriteIntSQL(TSQueryTextWrite write, T value) {
  char buffer[std::numeric_limits<T>::digits10 + 2];
  const auto result = std::to_chars(buffer, std::end(buffer), value);
  write({buffer, static_cast<size_t>(result.ptr - buffer)});
}

void WriteTokenizeSQL(TSQueryTextWrite write, std::string_view tokenizer) {
  write("::tokenize(");
  WriteQuotedSQL(write, tokenizer);
  write(")");
}

void WriteSlopSQL(TSQueryTextWrite write, int64_t slop) {
  write("::slop(");
  WriteIntSQL(write, slop);
  write(")");
}

void WriteMergeSQL(TSQueryTextWrite write, TSQueryMerge merge) {
  write("::merge(");
  WriteQuotedSQL(write, magic_enum::enum_name(merge));
  write(")");
}

void WriteMinMatchSQL(TSQueryTextWrite write, uint32_t min_match) {
  write("::min_match(");
  WriteIntSQL(write, min_match);
  write(")");
}

void WriteScoreSQL(TSQueryTextWrite write, std::string_view scorer) {
  write("::score(");
  if (scorer == irs::Unscored::type_name()) {
    write("NULL");
  } else {
    WriteVarcharSQL(write, scorer);
  }
  write(")");
}

std::string BoostOperand(std::string rendered) {
  if (rendered.size() >= 2 && rendered.front() == '\'' &&
      rendered.back() == '\'') {
    rendered += "::tsquery";
  }
  return rendered;
}

std::string RenderBoosted(std::string operand, double factor) {
  auto out = absl::StrCat("(", BoostOperand(std::move(operand)), " ^ ");
  WriteDoubleSQL(AppendTo(out), factor);
  out += ')';
  return out;
}

void WriteTSQueryPartsSQL(const TSQueryRowView& parts, TSQueryTextWrite write) {
  const bool boosted = parts.boost != 1.0f;
  if (boosted) {
    write("(");
  }
  const bool structured = IsStructuredText(parts.text);
  if (structured) {
    write("(");
    write(parts.text);
    write(")");
  } else {
    WriteVarcharSQL(write, parts.text);
  }
  if (!parts.tokenizer.empty()) {
    WriteTokenizeSQL(write, parts.tokenizer);
  }
  if (parts.slop != 0) {
    WriteSlopSQL(write, parts.slop);
  }
  if (boosted) {
    if (!structured && !IsChr0(parts.text) && parts.tokenizer.empty() &&
        parts.slop == 0) {
      write("::tsquery");
    }
    write(" ^ ");
    WriteDoubleSQL(write, static_cast<double>(parts.boost));
    write(")");
  }
  if (parts.merge != TSQueryMerge::Default) {
    WriteMergeSQL(write, parts.merge);
  }
  if (parts.min_match != 0) {
    WriteMinMatchSQL(write, parts.min_match);
  }
  if (!parts.scorer.empty()) {
    WriteScoreSQL(write, parts.scorer);
  }
}

}  // namespace

void WriteTSQueryValueText(const TSQueryRowView& parts,
                           TSQueryTextWrite write) {
  if (!HasModifiers(parts)) {
    write(parts.text);
    return;
  }
  WriteTSQueryPartsSQL(parts, write);
}

void WriteTSQueryRowText(const duckdb::RecursiveUnifiedVectorFormat& value,
                         duckdb::idx_t row, TSQueryTextWrite write) {
  const auto read_string = [&](duckdb::idx_t child) -> std::string_view {
    const auto& unified = value.children[child].unified;
    const auto idx = unified.sel->get_index(row);
    if (!unified.validity.RowIsValid(idx)) {
      return {};
    }
    return duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(unified)[idx]
      .AsView();
  };
  const auto read_flat = [&]<typename T>(duckdb::idx_t child, T fallback) {
    const auto& unified = value.children[child].unified;
    const auto idx = unified.sel->get_index(row);
    if (!unified.validity.RowIsValid(idx)) {
      return fallback;
    }
    return duckdb::UnifiedVectorFormat::GetData<T>(unified)[idx];
  };
  TSQueryRowView parts;
  parts.text = read_string(kTSQueryTextChild);
  parts.tokenizer = read_string(kTSQueryTokenizerChild);
  parts.scorer = read_string(kTSQueryScorerChild);
  parts.boost = read_flat(kTSQueryBoostChild, parts.boost);
  parts.slop = read_flat(kTSQuerySlopChild, parts.slop);
  parts.merge = static_cast<TSQueryMerge>(
    read_flat(kTSQueryMergeChild, static_cast<uint8_t>(parts.merge)));
  parts.min_match = read_flat(kTSQueryMinMatchChild, parts.min_match);
  WriteTSQueryValueText(parts, write);
}

std::string_view RenderTSQueryValueText(const TSQueryRowView& parts,
                                        std::string& scratch) {
  if (!HasModifiers(parts)) {
    return parts.text;
  }
  scratch.clear();
  WriteTSQueryPartsSQL(parts, AppendTo(scratch));
  return scratch;
}

namespace {

std::string RenderTSQueryValueConstant(const duckdb::Value& value) {
  auto parts = TryGetTSQueryParts(value);
  if (!parts) {
    return "NULL";
  }
  std::string out;
  WriteTSQueryPartsSQL(
    {
      .text = parts->text,
      .tokenizer = parts->tokenizer,
      .scorer = parts->scorer,
      .slop = parts->slop,
      .boost = parts->boost,
      .merge = parts->merge,
      .min_match = parts->min_match,
    },
    AppendTo(out));
  return out;
}

std::optional<std::string> RenderConstant(const duckdb::Value& value) {
  const auto& type = value.type();
  if (IsTSQueryStructType(type)) {
    return RenderTSQueryValueConstant(value);
  }
  if (value.IsNull()) {
    return "NULL";
  }
  if (IsTSQueryishType(type)) {
    const auto& children = ListOrArrayChildren(value);
    return absl::StrCat(
      "[",
      absl::StrJoin(children, ", ",
                    [](std::string* out, const duckdb::Value& v) {
                      absl::StrAppend(out, RenderTSQueryValueConstant(v));
                    }),
      "]");
  }
  return RenderPlainValue(value);
}

bool IsStringishTypeId(duckdb::LogicalTypeId id) {
  return id == duckdb::LogicalTypeId::VARCHAR ||
         id == duckdb::LogicalTypeId::BLOB ||
         id == duckdb::LogicalTypeId::STRING_LITERAL;
}

std::optional<duckdb::Value> TryFold(duckdb::ClientContext& context,
                                     const duckdb::Expression& expr) {
  duckdb::Value result;
  if (!expr.IsFoldable() ||
      !duckdb::ExpressionExecutor::TryEvaluateFoldable(
        context, expr, result,
        duckdb::NumericLimits<duckdb::idx_t>::Maximum())) {
    return std::nullopt;
  }
  return result;
}

std::optional<std::string> RenderCast(
  duckdb::ClientContext& context, const duckdb::BoundFunctionExpression& cast) {
  const auto& target = cast.GetReturnType();
  const auto& inner = duckdb::BoundCastExpression::Child(cast);
  const auto& source = inner.GetReturnType();
  if (const auto boost = TryGetBoostModifier(target)) {
    if (*boost < 0.0) {
      return std::nullopt;
    }
    auto child = RenderTSQueryExpression(context, inner);
    if (!child) {
      return std::nullopt;
    }
    return RenderBoosted(std::move(*child), *boost);
  }
  const auto suffixed = [&](auto&& write_suffix) -> std::optional<std::string> {
    auto child = RenderTSQueryExpression(context, inner);
    if (child) {
      write_suffix(AppendTo(*child));
    }
    return child;
  };
  if (const auto tokenizer = TryGetTokenizerModifier(target);
      !tokenizer.empty()) {
    return suffixed(
      [&](TSQueryTextWrite write) { WriteTokenizeSQL(write, tokenizer); });
  }
  if (const auto slop = TryGetSlopModifier(target)) {
    return suffixed(
      [&](TSQueryTextWrite write) { WriteSlopSQL(write, *slop); });
  }
  if (const auto merge = TryGetMergeModifier(target)) {
    return suffixed(
      [&](TSQueryTextWrite write) { WriteMergeSQL(write, *merge); });
  }
  if (const auto min_match = TryGetMinMatchModifier(target)) {
    return suffixed(
      [&](TSQueryTextWrite write) { WriteMinMatchSQL(write, *min_match); });
  }
  if (const auto scorer = TryGetScoreModifier(target)) {
    return suffixed(
      [&](TSQueryTextWrite write) { WriteScoreSQL(write, *scorer); });
  }
  if (IsTSQueryStructType(target)) {
    auto child = RenderTSQueryExpression(context, inner);
    if (!child || IsTSQueryStructType(source)) {
      return child;
    }
    return absl::StrCat(*child, "::tsquery");
  }
  if ((IsTSQueryStructType(source) && IsStringishTypeId(target.id())) ||
      (IsTSQueryishType(target) && !IsTSQueryishType(source) &&
       IsRenderableValueType(source))) {
    return RenderTSQueryExpression(context, inner);
  }
  return std::nullopt;
}

std::optional<std::string> RenderJoinedArgs(
  duckdb::ClientContext& context,
  std::span<const std::unique_ptr<duckdb::Expression>> children,
  std::span<const duckdb::Identifier> names, std::string_view open,
  std::string_view close) {
  std::string out{open};
  const auto first_named = children.size() - names.size();
  for (size_t i = 0; i < children.size(); ++i) {
    auto rendered = RenderTSQueryExpression(context, *children[i]);
    if (!rendered) {
      return std::nullopt;
    }
    if (i != 0) {
      out += ", ";
    }
    if (i >= first_named) {
      absl::StrAppend(
        &out, duckdb::SQLIdentifier::ToString(names[i - first_named]), " := ");
    }
    out += *rendered;
  }
  out += close;
  return out;
}

void FoldStructuredConstants(duckdb::ClientContext& context,
                             std::unique_ptr<duckdb::Expression>& expr) {
  if (!expr ||
      expr->GetExpressionClass() == duckdb::ExpressionClass::BOUND_CONSTANT) {
    return;
  }
  const auto& type = expr->GetReturnType();
  const bool list_of_tsquery = IsTSQueryishType(type) &&
                               !IsTSQueryStructType(type) &&
                               duckdb::BoundCastExpression::IsCast(*expr);
  if (!IsTSQueryishType(type) || list_of_tsquery) {
    if (auto value = TryFold(context, *expr)) {
      expr =
        std::make_unique<duckdb::BoundConstantExpression>(std::move(*value));
      return;
    }
  }
  duckdb::ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<duckdb::Expression>& child) {
      FoldStructuredConstants(context, child);
    });
}

std::optional<std::string> RenderTSQueryExpression(
  duckdb::ClientContext& context, const duckdb::Expression& expr) {
  switch (expr.GetExpressionClass()) {
    case duckdb::ExpressionClass::BOUND_CONSTANT:
      return RenderConstant(
        expr.Cast<duckdb::BoundConstantExpression>().GetValue());
    case duckdb::ExpressionClass::BOUND_FUNCTION: {
      const auto& func = expr.Cast<duckdb::BoundFunctionExpression>();
      if (duckdb::BoundCastExpression::IsCast(func)) {
        if (IsTSQueryishType(func.GetReturnType()) ||
            IsTSQueryishType(
              duckdb::BoundCastExpression::Child(func).GetReturnType())) {
          return RenderCast(context, func);
        }
        break;
      }
      if (IsTSQueryishType(func.GetReturnType())) {
        return RenderTSQueryCall(context, func);
      }
      break;
    }
    default:
      break;
  }
  if (IsTSQueryishType(expr.GetReturnType())) {
    return std::nullopt;
  }
  if (auto value = TryFold(context, expr)) {
    return RenderPlainValue(*value);
  }
  return std::nullopt;
}

std::optional<std::string> RenderTSQueryCall(
  duckdb::ClientContext& context, const duckdb::BoundFunctionExpression& call) {
  const auto name = call.Function().GetName().GetIdentifierName();
  const auto& children = call.GetChildren();
  if (name == "list_value" || name == "array_value") {
    return RenderJoinedArgs(context, children, {}, "[", "]");
  }
  switch (const auto op = ClassifyTSQueryFunction(name); op) {
    case TSQueryOp::Unknown:
      return std::nullopt;
    case TSQueryOp::Boost: {
      if (children.size() != 2) {
        return std::nullopt;
      }
      auto inner = RenderTSQueryExpression(context, *children[0]);
      auto factor = TryFold(context, *children[1]);
      if (!inner || !factor || factor->IsNull()) {
        return std::nullopt;
      }
      const auto coerced =
        factor->DefaultTryCastAs(duckdb::LogicalType::DOUBLE);
      if (!coerced || coerced->GetValue<double>() < 0.0) {
        return std::nullopt;
      }
      return RenderBoosted(std::move(*inner), coerced->GetValue<double>());
    }
    case TSQueryOp::Or:
    case TSQueryOp::And:
    case TSQueryOp::PhraseSeq: {
      if (children.size() != 2) {
        return std::nullopt;
      }
      auto lhs = RenderTSQueryExpression(context, *children[0]);
      auto rhs = RenderTSQueryExpression(context, *children[1]);
      if (!lhs || !rhs) {
        return std::nullopt;
      }
      return absl::StrCat("(", *lhs, " ", name, " ", *rhs, ")");
    }
    case TSQueryOp::Not: {
      if (children.size() != 1) {
        return std::nullopt;
      }
      auto inner = RenderTSQueryExpression(context, *children[0]);
      if (!inner) {
        return std::nullopt;
      }
      return absl::StrCat("(!!", *inner, ")");
    }
    default: {
      auto args = RenderJoinedArgs(
        context, children, call.Function().GetNamedArguments(), "(", ")");
      if (!args) {
        return std::nullopt;
      }
      return absl::StrCat(name, *args);
    }
  }
}

}  // namespace

bool IsTSQueryStructType(const duckdb::LogicalType& type) {
  if (type.id() != duckdb::LogicalTypeId::STRUCT) {
    return false;
  }
  const auto alias = type.GetAlias();
  return alias == kTSQueryTypeName || alias == kModifierTSQueryTypeName;
}

std::optional<TSQueryParts> TryGetTSQueryParts(const duckdb::Value& value) {
  if (!IsTSQueryStructType(value.type()) || value.IsNull()) {
    return std::nullopt;
  }
  const auto& children = duckdb::StructValue::GetChildren(value);
  if (children.size() <= kTSQueryBoostChild ||
      children[kTSQueryTextChild].IsNull()) {
    return std::nullopt;
  }
  TSQueryParts parts;
  parts.text = duckdb::StringValue::Get(children[kTSQueryTextChild]);
  if (!children[kTSQueryTokenizerChild].IsNull()) {
    parts.tokenizer =
      duckdb::StringValue::Get(children[kTSQueryTokenizerChild]);
  }
  if (!children[kTSQueryBoostChild].IsNull()) {
    parts.boost = children[kTSQueryBoostChild].GetValue<float>();
  }
  if (children.size() > kTSQuerySlopChild &&
      !children[kTSQuerySlopChild].IsNull()) {
    parts.slop = children[kTSQuerySlopChild].GetValue<uint16_t>();
  }
  if (children.size() > kTSQueryScorerChild &&
      !children[kTSQueryScorerChild].IsNull()) {
    parts.scorer = duckdb::StringValue::Get(children[kTSQueryScorerChild]);
  }
  if (children.size() > kTSQueryMergeChild &&
      !children[kTSQueryMergeChild].IsNull()) {
    parts.merge = static_cast<TSQueryMerge>(
      children[kTSQueryMergeChild].GetValue<uint8_t>());
  }
  if (children.size() > kTSQueryMinMatchChild &&
      !children[kTSQueryMinMatchChild].IsNull()) {
    parts.min_match = children[kTSQueryMinMatchChild].GetValue<uint32_t>();
  }
  return parts;
}

TSQueryParts TSQueryPartsForType(const duckdb::LogicalType& type,
                                 std::string_view text) {
  TSQueryParts parts;
  parts.text.assign(text);
  parts.tokenizer.assign(TryGetTokenizerModifier(type));
  if (const auto boost = TryGetBoostModifier(type)) {
    parts.boost = static_cast<float>(*boost);
  }
  if (const auto slop = TryGetSlopModifier(type)) {
    parts.slop = CheckedSlop(*slop);
  }
  if (auto scorer = TryGetScoreModifier(type)) {
    parts.scorer = std::move(*scorer);
  }
  if (const auto merge = TryGetMergeModifier(type)) {
    parts.merge = *merge;
  }
  if (const auto min_match = TryGetMinMatchModifier(type)) {
    parts.min_match = *min_match;
  }
  return parts;
}

duckdb::Value MakeTSQueryValue(const duckdb::LogicalType& type,
                               std::string_view text) {
  SDB_ASSERT(IsTSQueryStructType(type));
  const auto parts = TSQueryPartsForType(type, text);
  std::vector<duckdb::Value> children;
  children.reserve(7);
  children.emplace_back(parts.text);
  children.emplace_back(parts.tokenizer);
  children.emplace_back(duckdb::Value::FLOAT(parts.boost));
  children.emplace_back(duckdb::Value::USMALLINT(parts.slop));
  children.emplace_back(parts.scorer.empty()
                          ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                          : duckdb::Value{parts.scorer});
  children.emplace_back(
    duckdb::Value::UTINYINT(static_cast<uint8_t>(parts.merge)));
  children.emplace_back(duckdb::Value::UINTEGER(parts.min_match));
  return duckdb::Value::STRUCT(type, std::move(children));
}

std::optional<duckdb::Value> TryFoldTSQueryCall(
  duckdb::ClientContext& context, const duckdb::BoundFunctionExpression& call) {
  auto rendered = RenderTSQueryCall(context, call);
  if (!rendered || !IsStructuredText(*rendered)) {
    return std::nullopt;
  }
  return MakeTSQueryValue(MakeTSQueryType(), *rendered);
}

std::unique_ptr<duckdb::Expression> TryParseStructuredTSQueryText(
  std::string_view text, duckdb::ClientContext& context) {
  auto parsed = ParseWhitelisted(text);
  if (!parsed) {
    return nullptr;
  }
  const bool begin_transaction = !context.transaction.HasActiveTransaction();
  if (begin_transaction) {
    try {
      context.transaction.BeginTransaction();
    } catch (const std::exception&) {
      return nullptr;
    }
  }
  std::unique_ptr<duckdb::Expression> bound;
  try {
    auto binder = duckdb::Binder::CreateBinder(context);
    duckdb::ConstantBinder constant_binder(*binder, context, "TSQUERY");
    bound = constant_binder.Bind(parsed);
    if (bound) {
      FoldStructuredConstants(context, bound);
    }
  } catch (const irs::SqlException& ex) {
    const bool unresolved_call =
      ex.Error().errcode == ERRCODE_UNDEFINED_FUNCTION ||
      ex.Error().errcode == ERRCODE_AMBIGUOUS_FUNCTION;
    if (!unresolved_call) {
      if (begin_transaction) {
        context.transaction.Rollback(nullptr);
      }
      throw;
    }
    bound = nullptr;
  } catch (const std::exception&) {
    bound = nullptr;
  }
  if (begin_transaction) {
    try {
      context.transaction.Commit();
    } catch (const std::exception&) {
      bound = nullptr;
    }
  }
  if (bound && !IsTSQueryStructType(bound->GetReturnType())) {
    return nullptr;
  }
  return bound;
}

}  // namespace sdb::connector
