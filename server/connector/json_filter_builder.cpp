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

#include "connector/json_filter_builder.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>

#include <array>
#include <cmath>
#include <iresearch/analysis/keyword_tokenizer.hpp>
#include <iresearch/analysis/token_sinks.hpp>
#include <iresearch/index/path_tree.hpp>
#include <iresearch/json/json_common.hpp>
#include <iresearch/planner/expression/bound_between_expression.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/expression/bound_operator_expression.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/candidates_filter.hpp>
#include <iresearch/search/filters/granular_range_filter.hpp>
#include <iresearch/search/filters/range_filter.hpp>
#include <iresearch/search/scorers/constant_score.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/json_leaf.hpp>
#include <limits>
#include <memory>
#include <utility>
#include <vector>

namespace sdb::connector {
namespace {

enum class JsonAccessor : uint8_t {
  None,
  Key,
  KeyText,
  Segments,
  SegmentsText,
};

JsonAccessor JsonAccessorOf(const duckdb::Expression& expr) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_FUNCTION ||
      duckdb::BoundCastExpression::IsCast(expr)) {
    return JsonAccessor::None;
  }
  const auto& name = irs::utils::downCast<duckdb::BoundFunctionExpression>(expr)
                       .Function()
                       .GetName()
                       .GetIdentifierName();
  if (name == "json_extract") {
    return JsonAccessor::Key;
  }
  if (name == "->>" || name == "json_extract_string") {
    return JsonAccessor::KeyText;
  }
  if (name == "pg_json_extract_path" || name == "json_extract_path") {
    return JsonAccessor::Segments;
  }
  if (name == "pg_json_extract_path_text" || name == "json_extract_path_text") {
    return JsonAccessor::SegmentsText;
  }
  return JsonAccessor::None;
}

bool GivesText(JsonAccessor accessor) {
  return accessor == JsonAccessor::KeyText ||
         accessor == JsonAccessor::SegmentsText;
}

bool AppendSegment(const duckdb::Value& segment, irs::bstring& path) {
  if (segment.IsNull() ||
      segment.type().id() != duckdb::LogicalTypeId::VARCHAR) {
    return false;
  }
  const auto& text = duckdb::StringValue::Get(segment);
  if (int64_t index = 0; absl::SimpleAtoi(text, &index)) {
    return false;
  }
  irs::AppendKeyStep(path, text);
  return true;
}

bool AppendJsonPath(std::string_view text, irs::bstring& path) {
  if (text.empty() || text.front() != '$') {
    return false;
  }
  duckdb::JSONPath parsed;
  duckdb::JSONCommon::ParsePath(text.data(), text.size(), false, false, parsed);
  for (const auto& step : parsed.steps) {
    if (step.type == duckdb::JSONPathStepType::KEY) {
      irs::AppendKeyStep(path, step.key);
    } else if (step.type == duckdb::JSONPathStepType::ELEMENTS) {
      irs::AppendArrayStep(path);
    } else {
      return false;
    }
  }
  return true;
}

bool AppendAccessorSteps(const duckdb::BoundFunctionExpression& func,
                         JsonAccessor accessor, irs::bstring& path) {
  const auto& args = func.GetChildren();
  if (accessor == JsonAccessor::Key || accessor == JsonAccessor::KeyText) {
    SDB_ASSERT(args.size() == 2);
    const auto* key = TryGetUnmodifiedConstant(*args[1]);
    if (!key || key->IsNull() ||
        key->type().id() != duckdb::LogicalTypeId::VARCHAR) {
      return false;
    }
    const auto& text = duckdb::StringValue::Get(*key);
    if (!args[0]->GetReturnType().IsJSONType()) {
      return AppendJsonPath(text, path);
    }
    irs::AppendKeyStep(path, text);
    return true;
  }
  if (args.size() == 2 &&
      args[1]->GetReturnType().id() == duckdb::LogicalTypeId::LIST) {
    const auto* list = TryGetUnmodifiedConstant(*args[1]);
    if (!list || list->IsNull() ||
        list->type().id() != duckdb::LogicalTypeId::LIST) {
      return false;
    }
    for (const auto& segment : duckdb::ListValue::GetChildren(*list)) {
      if (!AppendSegment(segment, path)) {
        return false;
      }
    }
    return true;
  }
  for (size_t i = 1; i != args.size(); ++i) {
    const auto* segment = TryGetUnmodifiedConstant(*args[i]);
    if (!segment || !AppendSegment(*segment, path)) {
      return false;
    }
  }
  return true;
}

struct AccessorCall {
  const duckdb::BoundFunctionExpression* func;
  JsonAccessor accessor;
};

bool KeepsWholeStrings(const SearchColumnInfo& info) {
  return info.tokenizer.analyzer->type() ==
         irs::Type<irs::KeywordTokenizer>::id();
}

bool MayBeComposite(std::string_view text) {
  return text.starts_with('{') || text.starts_with('[');
}

constexpr std::string_view BoolText(bool value) {
  return value ? "true" : "false";
}

void AddBoolTexts(BoolTarget either, const SearchColumnInfo& info,
                  std::span<const irs::bstring> texts) {
  for (const bool value : {false, true}) {
    if (absl::c_linear_search(texts,
                              irs::ViewCast<irs::byte_type>(BoolText(value)))) {
      AddTerm(either, FieldOf(info), RefOf(info, irs::BoolMember(value)),
              irs::kSlotTerm, irs::kNoBoost, &irs::ForceConstScore());
    }
  }
}

struct JsonOperand {
  SearchColumnInfo info;
  bool text = false;
  absl::InlinedVector<const duckdb::LogicalType*, 2> casts;
};

bool ResolveOperand(const FilterContext& ctx, const duckdb::Expression& expr,
                    JsonOperand& operand) {
  const auto* cur = &expr;
  while (duckdb::BoundCastExpression::IsCast(*cur)) {
    operand.casts.push_back(&cur->GetReturnType());
    cur = &duckdb::BoundCastExpression::Child(
      irs::utils::downCast<duckdb::BoundFunctionExpression>(*cur));
  }
  operand.text = GivesText(JsonAccessorOf(*cur));
  return FoldJsonPath(ctx.column_getter, *cur, operand.info) &&
         operand.info.layout == irs::DictLayout::Json;
}

struct ValueRange {
  const duckdb::Value* min = nullptr;
  const duckdb::Value* max = nullptr;
};

bool AreValues(std::span<const ValueRange> ranges) {
  return absl::c_all_of(
    ranges, [](const ValueRange& range) { return range.min == range.max; });
}

struct RangeCondition {
  const duckdb::Expression* input = nullptr;
  std::vector<ValueRange> ranges;
};

const duckdb::Value* ConstantOf(const duckdb::Expression& expr) {
  return expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_CONSTANT
           ? &irs::utils::downCast<duckdb::BoundConstantExpression>(expr)
                .GetValue()
           : nullptr;
}

bool ReadComparison(const duckdb::BoundFunctionExpression& comparison,
                    RangeCondition& out) {
  const auto* input = &duckdb::BoundComparisonExpression::Left(comparison);
  const auto* bound = &duckdb::BoundComparisonExpression::Right(comparison);
  auto type = comparison.GetExpressionType();
  const auto* value = ConstantOf(*bound);
  if (!value) {
    std::swap(input, bound);
    type = duckdb::FlipComparisonExpression(type);
    value = ConstantOf(*bound);
  }
  if (!value || value->IsNull()) {
    return false;
  }
  out.input = input;
  switch (type) {
    case duckdb::ExpressionType::COMPARE_EQUAL:
      out.ranges.emplace_back(value, value);
      return true;
    case duckdb::ExpressionType::COMPARE_LESSTHAN:
    case duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO:
      out.ranges.emplace_back(nullptr, value);
      return true;
    case duckdb::ExpressionType::COMPARE_GREATERTHAN:
    case duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      out.ranges.emplace_back(value, nullptr);
      return true;
    default:
      return false;
  }
}

bool ReadBetween(const duckdb::BoundFunctionExpression& between,
                 RangeCondition& out) {
  const auto* min =
    ConstantOf(duckdb::BoundBetweenExpression::LowerBound(between));
  const auto* max =
    ConstantOf(duckdb::BoundBetweenExpression::UpperBound(between));
  if (!min || !max || min->IsNull() || max->IsNull()) {
    return false;
  }
  out.input = &duckdb::BoundBetweenExpression::Input(between);
  out.ranges.emplace_back(min, max);
  return true;
}

bool ReadIn(const duckdb::BoundOperatorExpression& in, RangeCondition& out) {
  const auto& children = in.GetChildren();
  out.input = children.front().get();
  out.ranges.reserve(children.size() - 1);
  for (size_t i = 1; i != children.size(); ++i) {
    const auto* value = ConstantOf(*children[i]);
    if (!value) {
      return false;
    }
    if (!value->IsNull()) {
      out.ranges.emplace_back(value, value);
    }
  }
  return !out.ranges.empty();
}

bool ReadBoolean(const duckdb::Expression& expr, RangeCondition& out) {
  static const std::array kValues{duckdb::Value::BOOLEAN(false),
                                  duckdb::Value::BOOLEAN(true)};
  const bool negated =
    expr.GetExpressionType() == duckdb::ExpressionType::OPERATOR_NOT;
  out.input = negated
                ? irs::utils::downCast<duckdb::BoundOperatorExpression>(expr)
                    .GetChildren()[0]
                    .get()
                : &expr;
  const auto& value = kValues[!negated];
  out.ranges.emplace_back(&value, &value);
  return duckdb::BoundCastExpression::IsCast(*out.input);
}

bool ReadCondition(const duckdb::Expression& expr, RangeCondition& out) {
  if (duckdb::BoundComparisonExpression::IsComparison(expr)) {
    return ReadComparison(
      irs::utils::downCast<duckdb::BoundFunctionExpression>(expr), out);
  }
  switch (expr.GetExpressionType()) {
    case duckdb::ExpressionType::COMPARE_BETWEEN:
      return ReadBetween(
        irs::utils::downCast<duckdb::BoundFunctionExpression>(expr), out);
    case duckdb::ExpressionType::COMPARE_IN:
      return ReadIn(irs::utils::downCast<duckdb::BoundOperatorExpression>(expr),
                    out);
    default:
      return ReadBoolean(expr, out);
  }
}

void AddCandidates(BoolTarget filter, const SearchColumnInfo& info,
                   std::vector<irs::DictMember> kinds,
                   irs::Filter::ptr condition) {
  auto& candidates = AddFilter<irs::Candidates>(filter);
  *candidates.mutable_field() = FieldOf(info);
  auto& options = *candidates.mutable_options();
  options.kinds = std::move(kinds);
  options.condition = std::move(condition);
}

bool AddTextEqual(BoolTarget either, const SearchColumnInfo& info,
                  std::string_view text) {
  if (MayBeComposite(text)) {
    return false;
  }
  if (KeepsWholeStrings(info)) {
    AddTerm(either, FieldOf(info), TextOf(info),
            irs::ViewCast<irs::byte_type>(text));
  } else {
    auto& analyzer = *info.tokenizer.analyzer;
    irs::ValueTokens<irs::TokenLayout::TermsPos> tokens{analyzer.Traits()};
    irs::ValueAnalyzer value_analyzer;
    if (!value_analyzer.Analyze(analyzer, duckdb::string_t::Unsafe(text),
                                tokens) ||
        tokens.terms().empty()) {
      return false;
    }
    TokenGroups groups;
    AppendTokenGroups(tokens.terms(), tokens.pos(), groups);
    AddTokenGroups(either, FieldOf(info), TextOf(info), groups, groups.size(),
                   irs::kNoBoost);
  }
  const irs::bstring term{irs::ViewCast<irs::byte_type>(text)};
  AddBoolTexts(either, info, {&term, 1});
  const auto scalar = irs::ScalarOfText(text);
  if (scalar.kind != irs::JsonLeafKind::Number) {
    return true;
  }
  irs::bstring number;
  irs::SetGranularNumericTerm(number, scalar.number);
  for (const auto member :
       {irs::DictMember::Numbers, irs::DictMember::TextNumbers}) {
    AddTerm(either, FieldOf(info), RefOf(info, member), number);
  }
  return true;
}

bool AddTextCandidates(BoolTarget filter, const SearchColumnInfo& info,
                       std::span<const ValueRange> ranges) {
  if (AreValues(ranges)) {
    auto node = std::make_unique<irs::BooleanFilter>();
    if (!absl::c_all_of(ranges, [&](const ValueRange& range) {
          return AddTextEqual({node.get(), irs::Occur::Should}, info,
                              duckdb::StringValue::Get(*range.min));
        })) {
      AddTerm(filter, FieldOf(info), irs::JsonLayout::kPresent, irs::kSlotTerm);
      return true;
    }
    SetMinMatch(*node, 1);
    filter.Add(std::move(node));
    return true;
  }
  if (!KeepsWholeStrings(info)) {
    return false;
  }
  SDB_ASSERT(ranges.size() == 1);
  auto strings = std::make_unique<irs::ByRange>();
  SetField(*strings, info);
  auto& bounds = strings->mutable_options()->range;
  const auto set_bound = [](const duckdb::Value* value, irs::bstring& term,
                            irs::BoundType& type) {
    if (value) {
      const std::string_view text = duckdb::StringValue::Get(*value);
      term.assign(irs::ViewCast<irs::byte_type>(text));
      type = irs::BoundType::Inclusive;
    }
  };
  set_bound(ranges.front().min, bounds.min, bounds.min_type);
  set_bound(ranges.front().max, bounds.max, bounds.max_type);
  AddStringCandidates(filter, info, {}, std::move(strings));
  return true;
}

bool AddBoolCandidates(BoolTarget filter, const SearchColumnInfo& info,
                       std::span<const ValueRange> ranges) {
  if (!AreValues(ranges)) {
    return false;
  }
  auto node = std::make_unique<irs::BooleanFilter>();
  for (const auto& range : ranges) {
    AddTerm({node.get(), irs::Occur::Should}, FieldOf(info),
            irs::BoolsOf(info.layout, duckdb::BooleanValue::Get(*range.min)),
            irs::kSlotTerm);
  }
  SetMinMatch(*node, 1);
  using enum irs::DictMember;
  AddCandidates(filter, info,
                {Numbers, False, True, TextFalse, TextTrue, JsonNulls},
                std::move(node));
  return true;
}

bool RoundingOf(const duckdb::LogicalType& type, double at, double& rounding) {
  switch (type.id()) {
    case duckdb::LogicalTypeId::DOUBLE:
      rounding = 0;
      return true;
    case duckdb::LogicalTypeId::FLOAT:
      rounding = std::abs(at) * std::numeric_limits<float>::epsilon() +
                 std::numeric_limits<float>::denorm_min();
      return true;
    case duckdb::LogicalTypeId::DECIMAL:
      rounding = 0.5 * std::pow(10., -duckdb::DecimalType::GetScale(type));
      return true;
    default:
      rounding = 0.5;
      return type.IsIntegral();
  }
}

bool WidenBound(const duckdb::Value* value,
                std::span<const duckdb::LogicalType* const> casts,
                double direction, double& bound) {
  if (!value) {
    bound = direction * std::numeric_limits<double>::infinity();
    return true;
  }
  if (!value->type().IsNumeric()) {
    return false;
  }
  bound = value->GetValue<double>();
  if (!std::isfinite(bound)) {
    return false;
  }
  for (const auto* cast : casts) {
    double rounding = 0;
    if (!RoundingOf(*cast, bound, rounding)) {
      return false;
    }
    bound += direction * rounding;
  }
  constexpr double kSlack = 8 * std::numeric_limits<double>::epsilon();
  bound += direction * std::abs(bound) * kSlack;
  return true;
}

struct NumberRange {
  double min;
  double max;
};

void MergeRanges(std::vector<NumberRange>& ranges) {
  SDB_ASSERT(!ranges.empty());
  absl::c_sort(ranges, [](const NumberRange& lhs, const NumberRange& rhs) {
    return lhs.min < rhs.min;
  });
  size_t last = 0;
  for (size_t i = 1; i < ranges.size(); ++i) {
    if (ranges[i].min <= ranges[last].max) {
      ranges[last].max = std::max(ranges[last].max, ranges[i].max);
    } else {
      ranges[++last] = ranges[i];
    }
  }
  ranges.resize(last + 1);
}

void AddNumberRange(BoolTarget either, const SearchColumnInfo& info,
                    irs::DictMember member, const NumberRange& numbers) {
  auto& range = AddFilter<irs::ByGranularRange>(either);
  SetField(range, info, RefOf(info, member));
  auto& bounds = range.mutable_options()->range;
  if (std::isfinite(numbers.min)) {
    irs::SetGranularNumericTerm(bounds.min, numbers.min);
    bounds.min_type = irs::BoundType::Inclusive;
  }
  if (std::isfinite(numbers.max)) {
    irs::SetGranularNumericTerm(bounds.max, numbers.max);
    bounds.max_type = irs::BoundType::Inclusive;
  }
}

bool AddNumberCandidates(BoolTarget filter, const JsonOperand& operand,
                         std::span<const ValueRange> ranges) {
  std::vector<NumberRange> numbers;
  numbers.reserve(ranges.size());
  for (const auto& range : ranges) {
    NumberRange number;
    if (!WidenBound(range.min, operand.casts, -1, number.min) ||
        !WidenBound(range.max, operand.casts, 1, number.max)) {
      return false;
    }
    numbers.push_back(number);
  }
  MergeRanges(numbers);
  using enum irs::DictMember;
  const auto& info = operand.info;
  auto node = std::make_unique<irs::BooleanFilter>();
  const BoolTarget either{node.get(), irs::Occur::Should};
  for (const auto& number : numbers) {
    if (!operand.text) {
      AddNumberRange(either, info, CastNumbers, number);
      continue;
    }
    AddNumberRange(either, info, Numbers, number);
    AddNumberRange(either, info, TextNumbers, number);
  }
  SetMinMatch(*node, 1);
  AddCandidates(filter, info,
                operand.text
                  ? std::vector{Numbers, TextNumbers, JsonNulls}
                  : std::vector{Numbers, False, True, TextNumbers, JsonNulls},
                std::move(node));
  return true;
}

void SetPath(SearchColumnInfo& info, irs::bstring path,
             irs::DictLayout layout) {
  info.path = std::move(path);
  info.layout = layout;
  info.text = irs::field_limits::invalid();
  info.key_field = irs::field_limits::invalid();
  info.column_stored = false;
}

}  // namespace

bool ReadsJsonPath(const duckdb::Expression& expr) {
  return JsonAccessorOf(expr) != JsonAccessor::None ||
         duckdb::ExpressionIterator::AnyChild(expr, ReadsJsonPath);
}

bool ReadsJsonText(const duckdb::Expression& expr) {
  return GivesText(JsonAccessorOf(expr)) ||
         duckdb::ExpressionIterator::AnyChild(expr, ReadsJsonText);
}

void SearchEveryPath(SearchColumnInfo& info) {
  if (!info.paths) {
    return;
  }
  irs::bstring path;
  irs::AppendDescendantStep(path);
  SetPath(info, std::move(path), irs::DictLayout::JsonList);
}

std::string_view JsonPlaceOf(const SearchColumnInfo& info) noexcept {
  if (info.path.empty()) {
    return "a list of JSON values";
  }
  return irs::HasDescendantStep(info.path) ? "a JSON column"
                                           : "a path of a JSON column";
}

bool FoldJsonPath(const ColumnGetter& columns, const duckdb::Expression& expr,
                  SearchColumnInfo& info) {
  absl::InlinedVector<AccessorCall, 4> chain;
  const auto* cur = &expr;
  const bool elements =
    duckdb::BoundCastExpression::IsCast(expr) &&
    expr.GetReturnType().id() == duckdb::LogicalTypeId::LIST &&
    duckdb::ListType::GetChildType(expr.GetReturnType()).IsJSONType();
  if (elements) {
    cur = &duckdb::BoundCastExpression::Child(
      irs::utils::downCast<duckdb::BoundFunctionExpression>(expr));
  }
  for (auto accessor = JsonAccessorOf(*cur); accessor != JsonAccessor::None;
       accessor = JsonAccessorOf(*cur)) {
    if (GivesText(accessor) && (elements || !chain.empty())) {
      return false;
    }
    const auto& func =
      irs::utils::downCast<duckdb::BoundFunctionExpression>(*cur);
    chain.emplace_back(&func, accessor);
    cur = func.GetChildren()[0].get();
  }
  if (chain.empty()) {
    return false;
  }
  if (duckdb::BoundCastExpression::IsCast(*cur)) {
    cur = &duckdb::BoundCastExpression::Child(
      irs::utils::downCast<duckdb::BoundFunctionExpression>(*cur));
  }
  const auto* col_ref = TryGetColumnRef(*cur);
  if (!col_ref) {
    return false;
  }
  irs::bstring path;
  size_t null_path = 0;
  for (auto it = chain.rbegin(); it != chain.rend(); ++it) {
    if (!AppendAccessorSteps(*it->func, it->accessor, path)) {
      return false;
    }
    if (!irs::HasArrayStep(path)) {
      null_path = path.size();
    }
  }
  if (elements) {
    irs::AppendArrayStep(path);
  }
  if (path.empty()) {
    return false;
  }
  auto column = columns(*col_ref);
  if (!column || !column->paths) {
    return false;
  }
  const auto layout =
    irs::HasArrayStep(path) ? irs::DictLayout::JsonList : irs::DictLayout::Json;
  info = std::move(*column);
  SetPath(info, std::move(path), layout);
  info.null_path = null_path;
  info.json_null = elements;
  info.try_cast =
    elements && duckdb::BoundCastExpression::IsTryCast(
                  irs::utils::downCast<duckdb::BoundFunctionExpression>(expr));
  info.logical_type = expr.GetReturnType();
  info.nullable = true;
  return true;
}

bool FoldJsonText(const ColumnGetter& columns, const duckdb::Expression& expr,
                  SearchColumnInfo& info) {
  return GivesText(JsonAccessorOf(expr)) && FoldJsonPath(columns, expr, info) &&
         info.layout == irs::DictLayout::Json;
}

absl::Status TextNotKept() {
  return absl::UnimplementedError(
    "The index doesn't keep how a number, an object or an array is written");
}

bool OnlyStringsStartWith(std::string_view prefix) {
  static constexpr std::string_view kWords[]{BoolText(false), BoolText(true),
                                             "nan", "infinity"};
  return !prefix.empty() && !absl::ascii_isdigit(prefix.front()) &&
         prefix.front() != '-' && !MayBeComposite(prefix) &&
         absl::c_none_of(kWords, [&](std::string_view word) {
           return absl::StartsWithIgnoreCase(word, prefix);
         });
}

absl::Status FromJsonText(BoolTarget filter, const FilterContext& ctx,
                          const SearchColumnInfo& info,
                          std::span<const duckdb::Value* const> values,
                          bool negated) {
  if (!KeepsWholeStrings(info)) {
    return absl::InvalidArgumentError(
      "The text of a path is not indexed by keyword analyzer");
  }
  std::vector<irs::bstring> terms;
  terms.reserve(values.size());
  bool has_null = false;
  for (const auto* value : values) {
    if (value->IsNull()) {
      has_null = true;
      continue;
    }
    SDB_ASSERT(value->type().id() == duckdb::LogicalTypeId::VARCHAR);
    const std::string_view text = duckdb::StringValue::Get(*value);
    if (MayBeComposite(text) ||
        irs::ScalarKindOf(text) == irs::JsonLeafKind::Number) {
      return TextNotKept();
    }
    terms.emplace_back(irs::ViewCast<irs::byte_type>(text));
  }
  if (terms.empty() || (negated && has_null)) {
    AddFilter<irs::Empty>(filter);
    return absl::OkStatus();
  }
  const auto either =
    AddGroup(negated ? NegateScoped(filter, info) : filter, irs::Occur::Should);
  either.node->SetBoost(ctx.boost);
  AddBoolTexts(either, info, terms);
  AddTermSet(either, FieldOf(info), TextOf(info), terms, /*min_match=*/1);
  SetMinMatch(*either.node, 1);
  return absl::OkStatus();
}

void AddStringCandidates(BoolTarget filter, const SearchColumnInfo& info,
                         std::string_view prefix, irs::Filter::ptr condition) {
  std::vector<irs::DictMember> kinds;
  if (!OnlyStringsStartWith(prefix)) {
    kinds = {irs::DictMember::Strings, irs::DictMember::JsonNulls};
  }
  AddCandidates(filter, info, std::move(kinds), std::move(condition));
}

bool AddJsonCandidates(BoolTarget filter, const FilterContext& ctx,
                       const duckdb::Expression& expr) {
  RangeCondition condition;
  if (!ReadCondition(expr, condition)) {
    return false;
  }
  JsonOperand operand;
  if (!ResolveOperand(ctx, *condition.input, operand)) {
    return false;
  }
  if (operand.casts.empty()) {
    return operand.text &&
           AddTextCandidates(filter, operand.info, condition.ranges);
  }
  if (operand.casts.size() == 1 &&
      operand.casts.front()->id() == duckdb::LogicalTypeId::BOOLEAN) {
    return AddBoolCandidates(filter, operand.info, condition.ranges);
  }
  return AddNumberCandidates(filter, operand, condition.ranges);
}

}  // namespace sdb::connector
