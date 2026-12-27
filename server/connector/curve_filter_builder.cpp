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

#include "connector/curve_filter_builder.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>

#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/planner/expression/bound_between_expression.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/expression/bound_operator_expression.hpp>
#include <iresearch/planner/expression_binder.hpp>
#include <iresearch/search/filters/all_filter.hpp>
#include <iresearch/search/filters/granular_range_filter.hpp>
#include <iresearch/search/scorers/constant_score.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

#include "connector/curve_index.hpp"
#include "connector/functions/search.hpp"
#include "connector/functions/ts_common.hpp"
#include "connector/functions/ts_query_codec.hpp"
#include "connector/geo_filter_builder.hpp"
#include "connector/geo_validate.hpp"
#include "connector/inet_filter_builder.hpp"

namespace sdb::connector {
namespace {

bool IsWideningCast(const duckdb::Expression& expression) {
  if (!duckdb::BoundCastExpression::IsCast(expression)) {
    return false;
  }
  const auto& source =
    duckdb::BoundCastExpression::Child(
      irs::utils::downCast<duckdb::BoundFunctionExpression>(expression))
      .GetReturnType();
  const auto& target = expression.GetReturnType();
  if (source.id() == duckdb::LogicalTypeId::FLOAT) {
    return target.id() == duckdb::LogicalTypeId::DOUBLE;
  }
  return source.IsIntegral() && target.IsIntegral() &&
         source.IsSigned() == target.IsSigned() &&
         duckdb::GetTypeIdSize(source.InternalType()) <
           duckdb::GetTypeIdSize(target.InternalType());
}

void AddBoxCandidates(duckdb::ClientContext& context, irs::BooleanFilter& root,
                      irs::field_id field, const sdb::curve::Box& box,
                      const sdb::curve::Options& options) {
  const auto intervals = sdb::curve::CoverBox(
    box, options,
    duckdb::Settings::Get<"sdb_curve_max_intervals", uint32_t>(context));
  if (intervals.empty()) {
    root.Add(std::make_unique<irs::Empty>(), irs::Occur::Must);
    return;
  }
  const auto size = sdb::curve::TermSize(options);
  const auto make_range = [&](const sdb::curve::CodeInterval& interval) {
    auto filter = std::make_unique<irs::ByGranularRange>();
    *filter->mutable_field_id() = field;
    filter->SetScorer(&irs::ForceConstScore());
    auto& range = filter->mutable_options()->range;
    range.min.assign(interval.min.data(), size);
    range.max.assign(interval.max.data(), size);
    range.min_type = irs::BoundType::Inclusive;
    range.max_type = irs::BoundType::Inclusive;
    return filter;
  };
  if (intervals.size() == 1) {
    root.Add(make_range(intervals.front()), irs::Occur::Must);
    return;
  }
  auto ranges = std::make_unique<irs::BooleanFilter>();
  for (const auto& interval : intervals) {
    ranges->Add(make_range(interval), irs::Occur::Should);
  }
  ranges->SetMinShouldMatch(1);
  root.Add(std::move(ranges), irs::Occur::Must);
}

std::optional<duckdb::Value> FoldBound(duckdb::ClientContext& context,
                                       const duckdb::Expression& expr) {
  duckdb::Value value;
  if (!expr.IsFoldable() ||
      !duckdb::ExpressionExecutor::TryEvaluateFoldable(
        context, expr, value,
        duckdb::NumericLimits<duckdb::idx_t>::Maximum())) {
    return std::nullopt;
  }
  return value;
}

void RaiseMin(uint64_t& min, CurveKey bound, bool inclusive, bool& empty) {
  if (!inclusive && bound.exact) {
    if (bound.key > std::numeric_limits<uint64_t>::max() - bound.step) {
      empty = true;
      return;
    }
    bound.key += bound.step;
  }
  min = std::max(min, bound.key);
}

void LowerMax(uint64_t& max, CurveKey bound, bool inclusive, bool& empty) {
  if (!inclusive && bound.exact) {
    if (bound.key < bound.step) {
      empty = true;
      return;
    }
    bound.key -= bound.step;
  }
  max = std::min(max, bound.key);
}

[[noreturn]] void ThrowUnsupportedQuery() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("sdb_curve() @@ supports only ts_between(ROW(...), ROW(...), "
            "lower_inclusive, upper_inclusive) with constant arguments"));
}

const duckdb::Value* Component(const duckdb::Value& bounds, uint32_t axis,
                               uint32_t dimensions) {
  if (bounds.IsNull()) {
    return nullptr;
  }
  if (!duckdb::StructType::IsStruct(bounds.type()) ||
      irs::pg::IsInet(bounds.type()) ||
      duckdb::StructType::GetChildCount(bounds.type()) != dimensions) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG("ts_between bounds of a sdb_curve() must be ROWs of ", dimensions,
              " values, got ", bounds.type().ToString()));
  }
  const auto& component = duckdb::StructValue::GetChildren(bounds)[axis];
  return component.IsNull() ? nullptr : &component;
}

CurveKey QueryKey(duckdb::ClientContext& context, const CurveAxis& axis,
                  const duckdb::Value& bound, uint32_t index) {
  auto key = CurveBoundKey(axis, bound);
  if (key && axis.family == CurveFamily::Float) {
    const auto common = duckdb::BoundComparisonExpression::BindComparison(
      context, axis.type, bound.type(), duckdb::ExpressionType::COMPARE_EQUAL);
    if (common == axis.type) {
      key = CurveBoundKey(axis, bound.DefaultCastAs(common));
    }
  }
  if (!key) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG("ts_between: bound ", bound.type().ToString(),
              " does not match coordinate ", index + 1, " of type ",
              axis.type.ToString(), "; cast the bound explicitly"));
  }
  return *key;
}

std::unique_ptr<duckdb::Expression> Compare(
  duckdb::ClientContext& context, duckdb::ExpressionType type,
  const duckdb::Expression& coordinate, const duckdb::Value& bound) {
  const auto common = duckdb::BoundComparisonExpression::BindComparison(
    context, coordinate.GetReturnType(), bound.type(), type);
  auto left = duckdb::BoundCastExpression::AddCastToType(
    context, coordinate.Copy(), common);
  auto right = duckdb::BoundCastExpression::AddCastToType(
    context, std::make_unique<duckdb::BoundConstantExpression>(bound), common);
  const auto collation =
    duckdb::ExpressionBinder::ComparisonCollationType(type);
  duckdb::ExpressionBinder::PushCollation(context, left, common, collation);
  duckdb::ExpressionBinder::PushCollation(context, right, common, collation);
  return duckdb::BoundComparisonExpression::Create(type, std::move(left),
                                                   std::move(right));
}

std::unique_ptr<duckdb::Expression> IsNotNull(
  const duckdb::Expression& coordinate) {
  auto check = std::make_unique<duckdb::BoundOperatorExpression>(
    duckdb::ExpressionType::OPERATOR_IS_NOT_NULL, duckdb::LogicalType::BOOLEAN);
  check->GetChildrenMutable().emplace_back(coordinate.Copy());
  return check;
}

void CollectRanges(const duckdb::Expression& expression,
                   NormalizeComponent normalize,
                   std::vector<CurveRange>& ranges) {
  using enum duckdb::ExpressionType;
  if (expression.GetExpressionClass() !=
        duckdb::ExpressionClass::BOUND_FUNCTION ||
      expression.HasParameter()) {
    return;
  }
  const auto add =
    [&](const duckdb::Expression& component, const duckdb::Expression* lower,
        const duckdb::Expression* upper, bool lower_inclusive = true,
        bool upper_inclusive = true) {
      if (auto normalized = normalize(PeelInetSortKey(component))) {
        ranges.emplace_back(std::move(normalized), lower, upper,
                            lower_inclusive, upper_inclusive);
      }
    };
  const auto& function =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(expression);
  if (expression.GetExpressionType() == COMPARE_BETWEEN) {
    add(duckdb::BoundBetweenExpression::Input(function),
        &duckdb::BoundBetweenExpression::LowerBound(function),
        &duckdb::BoundBetweenExpression::UpperBound(function),
        duckdb::BoundBetweenExpression::LowerInclusive(function),
        duckdb::BoundBetweenExpression::UpperInclusive(function));
    return;
  }
  if (!duckdb::BoundComparisonExpression::IsComparison(expression)) {
    return;
  }
  const auto& left = duckdb::BoundComparisonExpression::Left(function);
  const auto& right = duckdb::BoundComparisonExpression::Right(function);
  switch (expression.GetExpressionType()) {
    case COMPARE_EQUAL:
      add(left, &right, &right);
      add(right, &left, &left);
      break;
    case COMPARE_GREATERTHAN:
    case COMPARE_GREATERTHANOREQUALTO:
      add(left, &right, nullptr,
          expression.GetExpressionType() == COMPARE_GREATERTHANOREQUALTO);
      add(right, nullptr, &left, true,
          expression.GetExpressionType() == COMPARE_GREATERTHANOREQUALTO);
      break;
    case COMPARE_LESSTHAN:
    case COMPARE_LESSTHANOREQUALTO:
      add(left, nullptr, &right, true,
          expression.GetExpressionType() == COMPARE_LESSTHANOREQUALTO);
      add(right, &left, nullptr,
          expression.GetExpressionType() == COMPARE_LESSTHANOREQUALTO);
      break;
    default:
      break;
  }
}

}  // namespace

bool ClaimCurveMatch(duckdb::ClientContext& context, irs::BooleanFilter& root,
                     std::vector<std::unique_ptr<duckdb::Expression>>& filters,
                     size_t index, const ExpressionGetter& expressions) {
  const auto& conjunct = *filters[index];
  if (conjunct.GetExpressionClass() !=
        duckdb::ExpressionClass::BOUND_FUNCTION ||
      conjunct.HasParameter()) {
    return false;
  }
  const auto& match =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(conjunct);
  if (match.Function().GetName().GetIdentifierName() != kTSQueryMatch) {
    return false;
  }
  const auto& curve = *match.GetChildren()[0];
  const auto* spec = TryGetCurveSpec(curve);
  if (!spec) {
    return false;
  }
  const auto info = expressions(curve);
  if (!info) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("sdb_curve() @@ needs an index on the same sdb_curve() call"),
      ERR_HINT("Query the index relation and repeat the indexed call with the "
               "same coordinates and options."));
  }
  const auto* query = &UnwrapTSQueryCast(*match.GetChildren()[1]);
  std::unique_ptr<duckdb::Expression> parsed;
  if (query->GetExpressionClass() == duckdb::ExpressionClass::BOUND_CONSTANT) {
    const auto parts = TryGetTSQueryParts(
      irs::utils::downCast<duckdb::BoundConstantExpression>(*query).GetValue());
    if (parts && !HasModifiers(*parts)) {
      parsed = TryParseStructuredTSQueryText(parts->text, context);
    }
    if (!parsed) {
      ThrowUnsupportedQuery();
    }
    query = &UnwrapTSQueryCast(*parsed);
  }
  if (query->GetExpressionClass() != duckdb::ExpressionClass::BOUND_FUNCTION) {
    ThrowUnsupportedQuery();
  }
  const auto& between =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(*query);
  const auto& args = between.GetChildren();
  if (between.Function().GetName().GetIdentifierName() != kTSQBetween) {
    ThrowUnsupportedQuery();
  }
  const auto lower = FoldBound(context, *args[0]);
  const auto upper = FoldBound(context, *args[1]);
  const auto lower_inclusive = FoldBound(context, *args[2]);
  const auto upper_inclusive = FoldBound(context, *args[3]);
  if (!lower || !upper || !lower_inclusive || !upper_inclusive ||
      lower_inclusive->IsNull() || upper_inclusive->IsNull()) {
    ThrowUnsupportedQuery();
  }
  const auto include_lower = lower_inclusive->GetValue<bool>();
  const auto include_upper = upper_inclusive->GetValue<bool>();

  const auto dimensions = spec->options.dimensions;
  const auto coordinates = CurveCoordinates(curve);
  if (coordinates.size() != dimensions) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("sdb_curve() @@ needs the point written as ROW(...) "
              "of its coordinates"));
  }
  sdb::curve::Box box;
  bool empty = false;
  std::vector<std::unique_ptr<duckdb::Expression>> rechecks;
  rechecks.reserve(2 * dimensions);
  for (uint32_t axis = 0; axis < dimensions; ++axis) {
    const auto& target = spec->axes[axis];
    const auto& coordinate = *coordinates[axis];
    box.max[axis] = std::numeric_limits<uint64_t>::max();
    const auto* lo = Component(*lower, axis, dimensions);
    const auto* hi = Component(*upper, axis, dimensions);
    if (target.family == CurveFamily::Null) {
      empty = true;
    }
    if (lo) {
      if (target.family != CurveFamily::Null) {
        const auto bound = QueryKey(context, target, *lo, axis);
        if (!empty) {
          RaiseMin(box.min[axis], bound, include_lower, empty);
        }
      }
      rechecks.emplace_back(Compare(
        context,
        include_lower ? duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO
                      : duckdb::ExpressionType::COMPARE_GREATERTHAN,
        coordinate, *lo));
    }
    if (hi) {
      if (target.family != CurveFamily::Null) {
        const auto bound = QueryKey(context, target, *hi, axis);
        if (!empty) {
          LowerMax(box.max[axis], bound, include_upper, empty);
        }
      }
      rechecks.emplace_back(Compare(
        context,
        include_upper ? duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO
                      : duckdb::ExpressionType::COMPARE_LESSTHAN,
        coordinate, *hi));
    }
    if (!lo && !hi) {
      rechecks.emplace_back(IsNotNull(coordinate));
    }
    box.max[axis] |= CurveKeyPadding(target);
  }
  if (empty) {
    root.Add(std::make_unique<irs::Empty>(), irs::Occur::Must);
  } else {
    AddBoxCandidates(context, root, info->field_id, box, spec->options);
  }
  filters[index] = std::move(rechecks.front());
  for (size_t i = 1; i < rechecks.size(); ++i) {
    filters.emplace_back(std::move(rechecks[i]));
  }
  return true;
}

bool AddCartesianCandidates(
  duckdb::ClientContext& context, irs::BooleanFilter& root,
  std::span<const std::unique_ptr<duckdb::Expression>> filters,
  const duckdb::Expression& key, irs::field_id field,
  NormalizeComponent normalize) {
  const auto* spec = TryGetCartesianSpec(key);
  if (!spec) {
    return false;
  }
  const auto& indexed =
    *irs::utils::downCast<duckdb::BoundFunctionExpression>(key)
       .GetChildren()
       .front();
  constexpr std::array<std::string_view, 8> kPredicates{
    kGeoIntersects, kGeoContains, "st_within",  "st_covers",
    "st_coveredby", "st_touches", "st_crosses", "st_overlaps",
  };
  for (const auto& filter : filters) {
    if (filter->GetExpressionClass() !=
          duckdb::ExpressionClass::BOUND_FUNCTION ||
        filter->HasParameter()) {
      continue;
    }
    const auto& call =
      irs::utils::downCast<duckdb::BoundFunctionExpression>(*filter);
    const auto& args = call.GetChildren();
    if (args.size() != 2 ||
        absl::c_none_of(kPredicates, [&](std::string_view name) {
          return absl::EqualsIgnoreCase(call.Function().GetName(), name);
        })) {
      continue;
    }
    const size_t constant = args[0]->IsFoldable() ? 0 : 1;
    const auto& other = PeelSameTypeIdCast(*args[constant]);
    if (other.GetReturnType().id() != duckdb::LogicalTypeId::GEOMETRY ||
        !other.IsFoldable()) {
      continue;
    }
    const auto component = normalize(PeelSameTypeIdCast(*args[1 - constant]));
    if (!component || !component->Equals(indexed)) {
      continue;
    }
    const auto shape = FoldBound(context, other);
    if (!shape || shape->IsNull()) {
      continue;
    }
    if (duckdb::GeoType::HasCRS(shape->type())) {
      ValidateGeometryCartesian(shape->type(), "Cartesian query");
    }
    const auto cells =
      CoverCartesian(duckdb::StringValue::Get(*shape), spec->options);
    if (cells.empty()) {
      continue;
    }
    auto candidates = std::make_unique<irs::BooleanFilter>();
    candidates->SetScorer(&irs::ForceConstScore());
    for (const auto& term :
         CartesianTerms(cells, spec->options.hilbert, true)) {
      AddTerm({candidates.get(), irs::Occur::Should}, field,
              irs::StringListLayout::kStrings,
              irs::ViewCast<irs::byte_type>(std::string_view{term}),
              irs::kNoBoost, &irs::ForceConstScore());
    }
    candidates->SetMinShouldMatch(1);
    root.Add(std::move(candidates), irs::Occur::Must);
    return true;
  }
  return false;
}

std::vector<CurveRange> CollectCurveRanges(
  std::span<const std::unique_ptr<duckdb::Expression>> conjuncts,
  NormalizeComponent normalize) {
  std::vector<CurveRange> ranges;
  for (const auto& conjunct : conjuncts) {
    CollectRanges(*conjunct, normalize, ranges);
  }
  return ranges;
}

bool AddCurveRangeCandidates(duckdb::ClientContext& context,
                             irs::BooleanFilter& root,
                             std::span<const CurveRange> ranges,
                             const duckdb::Expression& key,
                             irs::field_id field) {
  const auto* spec = TryGetCurveSpec(key);
  if (!spec) {
    return false;
  }
  const auto coordinates = CurveCoordinates(key);
  if (coordinates.size() != spec->options.dimensions) {
    return false;
  }
  sdb::curve::Box box;
  bool empty = false;
  for (uint32_t axis = 0; axis < spec->options.dimensions; ++axis) {
    const auto& target = spec->axes[axis];
    bool has_lower = false;
    bool has_upper = false;
    box.max[axis] = std::numeric_limits<uint64_t>::max();
    const auto& indexed = *coordinates[axis];
    for (const auto& range : ranges) {
      const auto* component = range.component.get();
      bool matched = component->Equals(indexed);
      while (!matched && IsWideningCast(*component)) {
        component = &duckdb::BoundCastExpression::Child(
          irs::utils::downCast<duckdb::BoundFunctionExpression>(*component));
        matched = component->Equals(indexed);
      }
      if (!matched) {
        continue;
      }
      std::optional<CurveKey> lower;
      std::optional<CurveKey> upper;
      if (range.lower) {
        const auto value = FoldBound(context, *range.lower);
        if (!value || value->IsNull() ||
            !(lower = CurveBoundKey(target, *value))) {
          continue;
        }
      }
      if (range.upper) {
        const auto value = FoldBound(context, *range.upper);
        if (!value || value->IsNull() ||
            !(upper = CurveBoundKey(target, *value))) {
          continue;
        }
      }
      if (lower) {
        RaiseMin(box.min[axis], *lower, range.lower_inclusive, empty);
        has_lower = true;
      }
      if (upper) {
        LowerMax(box.max[axis], *upper, range.upper_inclusive, empty);
        has_upper = true;
      }
    }
    if (!has_lower || !has_upper) {
      return false;
    }
    box.max[axis] |= CurveKeyPadding(target);
  }
  if (empty) {
    root.Add(std::make_unique<irs::Empty>(), irs::Occur::Must);
    return true;
  }
  AddBoxCandidates(context, root, field, box, spec->options);
  return true;
}

}  // namespace sdb::connector
