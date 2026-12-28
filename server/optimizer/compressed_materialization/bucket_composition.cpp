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

#include "server/optimizer/compressed_materialization/bucket_composition.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>

#include <algorithm>
#include <cmath>
#include <numeric>

#include "iresearch/types/date_part_specifier.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/icu/datetime/zone_lut.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/binder.hpp"
#include "server/function/scalar/date/date_bucket_rewrite.hpp"
#include "server/function/scalar/operator/operators.hpp"
#include "server/function/scalar/timestamptz/bucket.hpp"
#include "server/function/scalar/timestamptz/casts.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"

namespace duckdb {

bool TryFoldConstant(ClientContext& context, const Expression& expr,
                     Value& value) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
    value = downCast<BoundConstantExpression>(expr).GetValue();
    return true;
  }
  return expr.IsFoldable() &&
         expr.GetExpressionClass() != ExpressionClass::BOUND_LAMBDA &&
         ExpressionExecutor::TryEvaluateFoldable(context, expr, value);
}

std::unique_ptr<Expression>& BucketRewriteInput(Expression& group,
                                                idx_t index) {
  auto& function = downCast<BoundFunctionExpression>(group);
  if (BoundCastExpression::IsCast(function)) {
    return BoundCastExpression::ChildMutable(function);
  }
  return function.GetChildrenMutable()[index];
}

std::unique_ptr<BucketRewrite> GetHookedBucketRewrite(ClientContext& context,
                                                      const Expression& group) {
  if (group.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  auto& function = downCast<BoundFunctionExpression>(group);
  if (BoundCastExpression::IsCast(function)) {
    return BoundCastExpression::GetBoundCast(function).UsesFunction(
             ICUMakeDate::CastToDate)
             ? ICUDateCastBucketRewrite(context, function)
             : nullptr;
  }
  if (!function.Function().HasBucketRewriteCallback()) {
    return nullptr;
  }
  return function.Function().GetBucketRewriteCallback()(context, function);
}

namespace {

constexpr int64_t SMALL_INTEGER_LIMIT = int64_t(1) << 52;
constexpr double EXACT_DOUBLE_LIMIT = double(int64_t(1) << 53);
constexpr double EXACT_FLOAT_LIMIT = double(int64_t(1) << 24);
constexpr double EPOCH_SECONDS_LIMIT = 1e13;
constexpr double EPOCH_MILLIS_LIMIT = 1e16;
constexpr idx_t MAX_WRAPPER_DEPTH = 8;

struct LeafInfo {
  enum class Kind : uint8_t {
    NUMERIC,
    DATE,
    OTHER,
  };
  Kind kind = Kind::OTHER;
  bool wall_clock = false;
  bool crosses_clocks = false;
  bool dynamic = false;
  bool floating = false;
  int64_t granularity = 0;
  int64_t min_drift = 0;
  int64_t max_drift = 0;
  int64_t drift_step = 0;
  ZoneOffsets offsets;
  int64_t multiple_of = 1;
  double magnitude = 0;
  double scale = 1;
  double offset = 0;
  double exact_limit = EXACT_DOUBLE_LIMIT;

  void Date(int64_t multiple, bool wall_clock_p) {
    kind = Kind::DATE;
    granularity = multiple;
    min_drift = 0;
    max_drift = 0;
    drift_step = 0;
    wall_clock = wall_clock_p;
  }
  void Numeric(int64_t multiple, double bound, bool dynamic_p) {
    kind = Kind::NUMERIC;
    multiple_of = multiple;
    magnitude = bound;
    dynamic = dynamic_p;
    scale = 1;
    offset = 0;
  }
  void Other() { kind = Kind::OTHER; }
  bool Representable(double limit) {
    exact_limit = std::min(limit, exact_limit);
    floating = true;
    return dynamic || magnitude * scale + offset <= exact_limit;
  }
  double ValueLimit() const {
    if (!floating || !dynamic) {
      return NumericLimits<double>::Maximum();
    }
    return (exact_limit - offset) / scale;
  }
  int64_t Multiple() const {
    return std::gcd(granularity,
                    min_drift == max_drift ? min_drift : drift_step);
  }
  bool KeepsApart() const { return max_drift - min_drift < granularity; }
  bool TryDrift(int64_t low, int64_t high, int64_t step) {
    drift_step = std::gcd(drift_step, step);
    return TryAddOperator::Operation(min_drift, low, min_drift) &&
           TryAddOperator::Operation(max_drift, high, max_drift);
  }
  bool TryShift(int64_t micros) {
    if (granularity == 0) {
      return true;
    }
    auto rest = micros % granularity;
    rest += rest < 0 ? granularity : 0;
    return TryDrift(rest, rest, rest);
  }
  bool TryCountByClock(bool wall) {
    if (wall_clock == wall) {
      return true;
    }
    wall_clock = wall;
    crosses_clocks = true;
    return wall ? TryDrift(offsets.min, offsets.max, offsets.step)
                : TryDrift(-offsets.max, -offsets.min, offsets.step);
  }
  bool TryResolveWallClock() {
    const auto gap = offsets.max - offsets.min;
    wall_clock = true;
    crosses_clocks = true;
    if (gap >= Interval::MICROS_PER_DAY || !TryDrift(0, gap, gap)) {
      return false;
    }
    auto instants = *this;
    return instants.TryCountByClock(false) && instants.KeepsApart();
  }
  bool TryTruncateToDays() {
    const auto first = DateTrunc::FloorDiv(min_drift, Interval::MICROS_PER_DAY);
    const auto last = DateTrunc::FloorDiv(max_drift, Interval::MICROS_PER_DAY);
    min_drift = first * Interval::MICROS_PER_DAY;
    max_drift = last * Interval::MICROS_PER_DAY;
    drift_step = Interval::MICROS_PER_DAY;
    return granularity % Interval::MICROS_PER_DAY == 0 && KeepsApart();
  }
};

struct Folder {
  explicit Folder(ClientContext& context_p) : context(context_p) {}

  bool IsConstant(const Expression& expr) const { return expr.IsFoldable(); }

  bool TryValue(const Expression& expr, Value& value) const {
    return TryFoldConstant(context, expr, value);
  }

  bool IsNonNullConstant(const Expression& expr) const {
    Value value;
    return TryValue(expr, value) && !value.IsNull();
  }

  ClientContext& context;
};

bool TryGetDouble(const Value& value, double& result) {
  if (value.IsNull() || !value.type().IsNumeric()) {
    return false;
  }
  auto casted = value.DefaultTryCastAs(LogicalType::DOUBLE);
  if (!casted) {
    return false;
  }
  result = casted->GetValue<double>();
  return std::isfinite(result);
}

bool TryCastToInteger(const Value& value, int64_t& result) {
  auto casted = value.DefaultTryCastAs(LogicalType::BIGINT);
  if (!casted) {
    return false;
  }
  result = casted->GetValue<int64_t>();
  return true;
}

bool TryGetInteger(const Value& value, int64_t& result) {
  return !value.IsNull() && value.type().IsIntegral() &&
         TryCastToInteger(value, result);
}

std::string_view FunctionName(const Expression& expr) {
  return downCast<BoundFunctionExpression>(expr)
    .Function()
    .GetName()
    .GetIdentifierName();
}

std::unique_ptr<Expression> ReplaceColumn(
  std::unique_ptr<Expression> expr, std::unique_ptr<Expression>& replacement) {
  if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    return std::move(replacement);
  }
  ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<Expression>& child) {
      if (replacement) {
        child = ReplaceColumn(std::move(child), replacement);
      }
    });
  return expr;
}

class NumericBucketRewrite : public BucketRewrite {
 public:
  NumericBucketRewrite(ClientContext& context_p, const Expression& expr_p,
                       Expression& column_p)
    : context(context_p),
      expr(expr_p.Copy()),
      column(column_p),
      type(expr_p.GetReturnType()),
      signed_zero(
        type.IsFloating() &&
        expr_p.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
        NameIn(FunctionName(expr_p), {"ceil", "ceiling", "trunc", "round"})) {}

  idx_t InputIndex() const override { return 0; }
  optional_ptr<Expression> CustomInput() const override { return &column; }
  bool TryBucketRange(const BaseStatistics& stats, int64_t& min_bucket,
                      int64_t& max_bucket) override {
    if (stats.GetStatsType() != StatisticsType::NUMERIC_STATS ||
        !NumericStats::HasMinMax(stats)) {
      return false;
    }
    const auto min = NumericStats::Min(stats);
    const auto max = NumericStats::Max(stats);
    int64_t lo = 0;
    int64_t hi = 0;
    if (!FiniteBound(min) || !FiniteBound(max) || !TryEvaluateAt(min, lo) ||
        !TryEvaluateAt(max, hi)) {
      return false;
    }
    min_bucket = std::min(lo, hi) - 1;
    max_bucket = std::max(lo, hi) + 1;
    return !signed_zero || std::min(lo, hi) > 0 || std::max(lo, hi) < 0;
  }
  std::unique_ptr<Expression> Bucket(
    std::unique_ptr<Expression> input) const override {
    return BoundCastExpression::AddCastToType(
      context, ReplaceColumn(expr->Copy(), input), LogicalType::BIGINT);
  }
  std::unique_ptr<Expression> Unbucket(
    std::unique_ptr<Expression> bucket) const override {
    return BoundCastExpression::AddCastToType(context, std::move(bucket), type);
  }

 private:
  static bool FiniteBound(const Value& bound) {
    if (bound.IsNull()) {
      return false;
    }
    if (!bound.type().IsFloating()) {
      return true;
    }
    return std::isfinite(bound.GetValue<double>());
  }

  bool TryEvaluateAt(const Value& bound, int64_t& result) const {
    if (bound.type() != column.GetReturnType()) {
      return false;
    }
    std::unique_ptr<Expression> constant =
      std::make_unique<BoundConstantExpression>(bound);
    auto evaluated = ReplaceColumn(expr->Copy(), constant);
    Value value;
    if (!evaluated->IsFoldable() ||
        !ExpressionExecutor::TryEvaluateFoldable(context, *evaluated, value) ||
        value.IsNull()) {
      return false;
    }
    return ToBucket(value, result);
  }

  static bool ToBucket(const Value& value, int64_t& result) {
    if (value.type().IsFloating()) {
      const auto d = value.GetValue<double>();
      if (!std::isfinite(d) || std::fabs(d) > double(SMALL_INTEGER_LIMIT) ||
          d != std::floor(d)) {
        return false;
      }
      result = int64_t(d);
      return true;
    }
    return TryCastToInteger(value, result) && result >= -SMALL_INTEGER_LIMIT &&
           result <= SMALL_INTEGER_LIMIT;
  }

  ClientContext& context;
  std::unique_ptr<Expression> expr;
  Expression& column;
  LogicalType type;
  bool signed_zero;
};

bool DateTyped(const Expression& expr) {
  const auto& type = expr.GetReturnType();
  return type.id() == LogicalTypeId::DATE || LogicalType::TypeIsTimestamp(type);
}

bool ZonedTyped(const LogicalType& type) {
  return type.id() == LogicalTypeId::TIMESTAMP_TZ ||
         type.id() == LogicalTypeId::TIMESTAMP_TZ_NS;
}

optional_ptr<Expression> UnwrapDateCasts(optional_ptr<Expression> expr) {
  while (expr && BoundCastExpression::IsCast(*expr)) {
    auto& cast = downCast<BoundFunctionExpression>(*expr);
    auto& child = BoundCastExpression::ChildMutable(cast);
    if (BoundCastExpression::IsTryCast(cast) || !DateTyped(cast) ||
        !DateTyped(*child) ||
        ZonedTyped(cast.GetReturnType()) !=
          ZonedTyped(child->GetReturnType())) {
      return nullptr;
    }
    expr = child.get();
  }
  return expr;
}

bool IsEpochBase(const Folder& folder, Expression& expr,
                 optional_ptr<Expression>& column, idx_t& columns) {
  auto& children = downCast<BoundFunctionExpression>(expr).GetChildrenMutable();
  const auto& name = FunctionName(expr);
  optional_ptr<Expression> argument;
  if (children.size() == 1 &&
      NameIn(name, {"epoch", "epoch_ms", "epoch_us", "epoch_ns"})) {
    argument = children[0].get();
  } else if (children.size() == 2 &&
             NameIn(name, {"date_part", "datepart", "extract"})) {
    Value part;
    if (folder.TryValue(*children[0], part) &&
        part.type().id() == LogicalTypeId::VARCHAR &&
        absl::EqualsIgnoreCase(StringValue::Get(part), "epoch")) {
      argument = children[1].get();
    }
  }
  argument = UnwrapDateCasts(argument);
  if (!argument ||
      argument->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
      !DateTyped(*argument)) {
    return false;
  }
  columns++;
  column = argument;
  return true;
}

bool IsMonotone(const Folder& folder, Expression& expr,
                optional_ptr<Expression>& column, idx_t& columns) {
  if (folder.IsConstant(expr)) {
    return true;
  }
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_COLUMN_REF:
      columns++;
      column = &expr;
      return expr.GetReturnType().IsNumeric();
    case ExpressionClass::BOUND_FUNCTION: {
      if (BoundCastExpression::IsCast(expr)) {
        auto& cast = downCast<BoundFunctionExpression>(expr);
        auto& child = BoundCastExpression::ChildMutable(cast);
        return !BoundCastExpression::IsTryCast(cast) &&
               cast.GetReturnType().IsNumeric() &&
               child->GetReturnType().IsNumeric() &&
               IsMonotone(folder, *child, column, columns);
      }
      auto& children =
        downCast<BoundFunctionExpression>(expr).GetChildrenMutable();
      const auto& name = FunctionName(expr);
      if (IsEpochBase(folder, expr, column, columns)) {
        return true;
      }
      if (children.size() == 2 && NameIn(name, {"+", "-", "*"})) {
        return !ArithmeticWraps(downCast<BoundFunctionExpression>(expr)) &&
               (folder.IsConstant(*children[0]) ||
                folder.IsConstant(*children[1])) &&
               IsMonotone(folder, *children[0], column, columns) &&
               IsMonotone(folder, *children[1], column, columns);
      }
      if (children.size() == 2 && NameIn(name, {"/", "//", "round", "trunc"})) {
        return folder.IsNonNullConstant(*children[1]) &&
               IsMonotone(folder, *children[0], column, columns);
      }
      if (children.size() == 1 && name == "-" &&
          ArithmeticWraps(downCast<BoundFunctionExpression>(expr))) {
        return false;
      }
      if (children.size() == 1 &&
          NameIn(name,
                 {"-", "floor", "ceil", "ceiling", "trunc", "round", "ln",
                  "log", "log2", "log10", "sqrt", "exp", "cbrt", "sign"})) {
        return IsMonotone(folder, *children[0], column, columns);
      }
      return false;
    }
    default:
      return false;
  }
}

bool IntegerValued(const Folder& folder, const Expression& expr) {
  if (expr.GetReturnType().IsIntegral()) {
    return true;
  }
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  auto& children = downCast<BoundFunctionExpression>(expr).GetChildren();
  const auto& name = FunctionName(expr);
  if (NameIn(name, {"floor", "ceil", "ceiling", "sign"})) {
    return true;
  }
  if (NameIn(name, {"round", "trunc"})) {
    if (children.size() == 1) {
      return true;
    }
    Value scale;
    int64_t digits = 0;
    return folder.TryValue(*children[1], scale) &&
           TryGetInteger(scale, digits) && digits <= 0;
  }
  return false;
}

std::unique_ptr<NumericBucketRewrite> TryNumericLeaf(const Folder& folder,
                                                     Expression& expr) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF ||
      !expr.GetReturnType().IsNumeric() || !IntegerValued(folder, expr)) {
    return nullptr;
  }
  optional_ptr<Expression> column;
  idx_t columns = 0;
  if (!IsMonotone(folder, expr, column, columns) || columns != 1) {
    return nullptr;
  }
  return std::make_unique<NumericBucketRewrite>(folder.context, expr, *column);
}

class CaseBucketRewrite : public BucketRewrite {
 public:
  CaseBucketRewrite(Expression& group_p, std::vector<Value> values_p,
                    std::vector<int64_t> branches_p, int64_t else_branch_p)
    : group(group_p),
      type(group_p.GetReturnType()),
      values(std::move(values_p)),
      branches(std::move(branches_p)),
      else_branch(else_branch_p) {}

  idx_t InputIndex() const override { return 0; }
  optional_ptr<Expression> CustomInput() const override { return &group; }
  bool TryConstantRange(int64_t& min_bucket,
                        int64_t& max_bucket) const override {
    min_bucket = 0;
    max_bucket = NumericCast<int64_t>(values.size()) - 1;
    return true;
  }
  bool TryBucketRange(const BaseStatistics& stats, int64_t& min_bucket,
                      int64_t& max_bucket) override {
    return TryConstantRange(min_bucket, max_bucket);
  }
  std::unique_ptr<Expression> Bucket(
    std::unique_ptr<Expression> input) const override {
    auto& original = downCast<BoundCaseExpression>(*input);
    auto result = std::make_unique<BoundCaseExpression>(LogicalType::BIGINT);
    idx_t index = 0;
    for (auto& check : original.CaseChecksMutable()) {
      BoundCaseCheck bucketed;
      bucketed.when_expr = std::move(check.when_expr);
      bucketed.then_expr = Index(branches[index++]);
      result->CaseChecksMutable().push_back(std::move(bucketed));
    }
    result->ElseMutable() = Index(else_branch);
    return std::move(result);
  }
  std::unique_ptr<Expression> Unbucket(
    std::unique_ptr<Expression> bucket) const override {
    auto result = std::make_unique<BoundCaseExpression>(type);
    for (idx_t i = 0; i < values.size(); i++) {
      BoundCaseCheck check;
      check.when_expr = BoundComparisonExpression::Create(
        ExpressionType::COMPARE_EQUAL, bucket->Copy(),
        std::make_unique<BoundConstantExpression>(
          Value::BIGINT(NumericCast<int64_t>(i))));
      check.then_expr = std::make_unique<BoundConstantExpression>(values[i]);
      result->CaseChecksMutable().push_back(std::move(check));
    }
    result->ElseMutable() =
      std::make_unique<BoundConstantExpression>(Value(type));
    return std::move(result);
  }

 private:
  static std::unique_ptr<Expression> Index(int64_t branch) {
    return std::make_unique<BoundConstantExpression>(
      branch < 0 ? Value(LogicalType::BIGINT) : Value::BIGINT(branch));
  }

  Expression& group;
  LogicalType type;
  std::vector<Value> values;
  std::vector<int64_t> branches;
  int64_t else_branch;
};

std::unique_ptr<CaseBucketRewrite> TryCaseLeaf(const Folder& folder,
                                               Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_CASE ||
      expr.IsVolatile()) {
    return nullptr;
  }
  auto& kase = downCast<BoundCaseExpression>(expr);
  std::vector<Value> values;
  std::vector<int64_t> branches;
  auto branch_of = [&](const Expression& result, int64_t& branch) {
    Value value;
    if (!folder.TryValue(result, value)) {
      return false;
    }
    if (value.IsNull()) {
      branch = -1;
      return true;
    }
    for (idx_t i = 0; i < values.size(); i++) {
      if (values[i] == value) {
        branch = NumericCast<int64_t>(i);
        return true;
      }
    }
    branch = NumericCast<int64_t>(values.size());
    values.push_back(value);
    return true;
  };
  for (auto& check : kase.CaseChecks()) {
    int64_t branch = 0;
    if (!branch_of(*check.then_expr, branch)) {
      return nullptr;
    }
    branches.push_back(branch);
  }
  int64_t else_branch = 0;
  if (branches.empty() || !branch_of(kase.Else(), else_branch) ||
      values.empty()) {
    return nullptr;
  }
  return std::make_unique<CaseBucketRewrite>(expr, std::move(values),
                                             std::move(branches), else_branch);
}

struct Leaf {
  std::unique_ptr<BucketRewrite> rewrite;
  optional_ptr<Expression> input;
  LeafInfo info;
};

bool TryLeaf(const Folder& folder, Expression& expr, Leaf& leaf) {
  if (auto hooked = GetHookedBucketRewrite(folder.context, expr)) {
    leaf.input = BucketRewriteInput(expr, hooked->InputIndex()).get();
    if (const auto granularity = hooked->GranularityMicros(); granularity > 0) {
      leaf.info.Date(granularity,
                     granularity == Interval::MICROS_PER_DAY &&
                       hooked->Grid().family == BucketGrid::Family::ZONED);
    }
    if (expr.GetReturnType().id() == LogicalTypeId::DATE) {
      leaf.info.Date(Interval::MICROS_PER_DAY, false);
    }
    leaf.rewrite = std::move(hooked);
    return true;
  }
  if (auto numeric = TryNumericLeaf(folder, expr)) {
    leaf.input = numeric->CustomInput();
    leaf.info.Numeric(1, double(SMALL_INTEGER_LIMIT), true);
    leaf.rewrite = std::move(numeric);
    return true;
  }
  if (auto kase = TryCaseLeaf(folder, expr)) {
    leaf.input = kase->CustomInput();
    leaf.info.Other();
    leaf.rewrite = std::move(kase);
    return true;
  }
  return false;
}

optional_ptr<Expression> SingleNonConstantChild(const Folder& folder,
                                                Expression& expr,
                                                idx_t& index) {
  if (BoundCastExpression::IsCast(expr)) {
    index = 0;
    return BoundCastExpression::ChildMutable(
             downCast<BoundFunctionExpression>(expr))
      .get();
  }
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  optional_ptr<Expression> found;
  auto& children = downCast<BoundFunctionExpression>(expr).GetChildrenMutable();
  for (idx_t i = 0; i < children.size(); i++) {
    if (folder.IsNonNullConstant(*children[i])) {
      continue;
    }
    if (found) {
      return nullptr;
    }
    found = children[i].get();
    index = i;
  }
  return found;
}

bool CastAllowed(const BoundFunctionExpression& cast, LeafInfo& info) {
  if (BoundCastExpression::IsTryCast(cast)) {
    return false;
  }
  const auto& source_type = BoundCastExpression::Child(cast).GetReturnType();
  const auto source = source_type.id();
  const auto& target = cast.GetReturnType();
  if (target.id() == LogicalTypeId::VARCHAR) {
    info.Other();
    return true;
  }
  if (source == LogicalTypeId::DATE) {
    switch (target.id()) {
      case LogicalTypeId::TIMESTAMP:
      case LogicalTypeId::TIMESTAMP_NS:
      case LogicalTypeId::TIMESTAMP_MS:
      case LogicalTypeId::TIMESTAMP_SEC:
        return true;
      case LogicalTypeId::TIMESTAMP_TZ:
        return info.kind == LeafInfo::Kind::DATE && info.TryResolveWallClock();
      default:
        return false;
    }
  }
  if (info.kind == LeafInfo::Kind::NUMERIC && source_type.IsNumeric() &&
      target.IsNumeric()) {
    if (target.id() == LogicalTypeId::FLOAT) {
      return info.Representable(EXACT_FLOAT_LIMIT);
    }
    if (target.IsFloating()) {
      return info.Representable(EXACT_DOUBLE_LIMIT);
    }
    return true;
  }
  if (info.kind != LeafInfo::Kind::DATE || info.granularity <= 0) {
    return false;
  }
  const bool zoned_source = source == LogicalTypeId::TIMESTAMP_TZ;
  if (source != LogicalTypeId::TIMESTAMP && !zoned_source) {
    return false;
  }
  if (zoned_source && !info.TryCountByClock(true)) {
    return false;
  }
  switch (target.id()) {
    case LogicalTypeId::DATE:
      return info.TryTruncateToDays();
    case LogicalTypeId::TIMESTAMP:
      return info.KeepsApart();
    case LogicalTypeId::TIMESTAMP_TZ:
      return info.TryResolveWallClock();
    case LogicalTypeId::TIMESTAMP_NS:
      info.Other();
      return !zoned_source;
    case LogicalTypeId::TIMESTAMP_MS:
      info.Other();
      return !zoned_source && info.Multiple() % Interval::MICROS_PER_MSEC == 0;
    case LogicalTypeId::TIMESTAMP_SEC:
      info.Other();
      return !zoned_source && info.Multiple() % Interval::MICROS_PER_SEC == 0;
    default:
      return false;
  }
}

bool TryShift(LeafInfo& info, const LogicalType& type, int64_t days,
              int64_t micros) {
  if (!ZonedTyped(type)) {
    return info.TryShift(days) && info.TryShift(micros);
  }
  if (micros != 0 && (!info.TryCountByClock(false) || !info.TryShift(micros))) {
    return false;
  }
  if (days == 0) {
    return true;
  }
  return info.TryCountByClock(true) && info.TryShift(days) &&
         info.TryResolveWallClock() &&
         (micros == 0 || info.TryCountByClock(false));
}

bool NumericStep(std::string_view name, idx_t child_index,
                 const Value& constant, const LogicalType& result_type,
                 LeafInfo& info) {
  double factor = 0;
  int64_t integer = 0;
  if (!TryGetDouble(constant, factor)) {
    return false;
  }
  const bool integral_constant = TryGetInteger(constant, integer);
  if (name == "+" || name == "-") {
    if (name == "-" && child_index == 1) {
      return false;
    }
    info.offset += std::fabs(factor);
    info.multiple_of =
      integral_constant ? std::gcd(info.multiple_of, integer) : 1;
  } else if (name == "*") {
    if (factor == 0) {
      return false;
    }
    info.scale *= std::fabs(factor);
    info.offset *= std::fabs(factor);
    int64_t multiple = 0;
    if (!integral_constant || integer == std::numeric_limits<int64_t>::min() ||
        !TryMultiplyOperator::Operation(info.multiple_of, std::abs(integer),
                                        multiple)) {
      multiple = 1;
    }
    info.multiple_of = multiple;
  } else if (name == "/" || name == "//") {
    if (child_index != 0 || factor == 0) {
      return false;
    }
    if (result_type.IsIntegral()) {
      if (!integral_constant || info.multiple_of % integer != 0) {
        return false;
      }
      info.multiple_of /= std::abs(integer);
    } else {
      info.multiple_of = 1;
    }
    info.scale /= std::fabs(factor);
    info.offset /= std::fabs(factor);
  } else {
    return false;
  }
  if (result_type.IsFloating()) {
    return info.Representable(result_type.id() == LogicalTypeId::FLOAT
                                ? EXACT_FLOAT_LIMIT
                                : EXACT_DOUBLE_LIMIT);
  }
  return true;
}

bool ArithmeticWrapper(const Folder& folder, const Expression& expr,
                       std::string_view name, idx_t child_index,
                       const LogicalType& child_type, LeafInfo& info) {
  auto& children = downCast<BoundFunctionExpression>(expr).GetChildren();
  Value constant;
  if (!folder.TryValue(*children[1 - child_index], constant)) {
    return false;
  }
  if (info.kind == LeafInfo::Kind::NUMERIC) {
    return expr.GetReturnType().IsNumeric() &&
           NumericStep(name, child_index, constant, expr.GetReturnType(), info);
  }
  if (info.kind != LeafInfo::Kind::DATE || child_index != 0 ||
      !NameIn(name, {"+", "-"})) {
    return false;
  }
  int64_t days = 0;
  int64_t micros = 0;
  if (constant.type().id() == LogicalTypeId::INTERVAL) {
    const auto shift = constant.GetValue<interval_t>();
    if (shift.months != 0) {
      return false;
    }
    days = shift.days;
    micros = shift.micros;
  } else if (child_type.id() != LogicalTypeId::DATE ||
             !TryGetInteger(constant, days)) {
    return false;
  }
  const int64_t sign = name == "-" ? -1 : 1;
  return TryMultiplyOperator::Operation(days, sign * Interval::MICROS_PER_DAY,
                                        days) &&
         TryMultiplyOperator::Operation(micros, sign, micros) &&
         TryShift(info, child_type, days, micros);
}

bool EpochInverseWrapper(std::string_view name, LeafInfo& info) {
  if (info.kind != LeafInfo::Kind::NUMERIC) {
    return false;
  }
  const double unit = name == "to_timestamp" ? 1e6
                      : name == "epoch_ms"   ? 1e3
                                             : 1;
  const double spacing =
    (info.dynamic ? info.scale : double(info.multiple_of)) * unit;
  if (spacing < 1) {
    return false;
  }
  const double shift = (info.dynamic ? info.offset : 0) * unit;
  const bool whole = spacing == std::floor(spacing) &&
                     shift == std::floor(shift) && spacing < 1e18 &&
                     shift < 1e18;
  info.Date(whole ? std::gcd(int64_t(spacing), int64_t(shift)) : 0, false);
  return true;
}

bool EpochWrapper(std::string_view name, const LogicalType& type,
                  LeafInfo& info) {
  if (info.kind != LeafInfo::Kind::DATE || info.granularity <= 0) {
    return false;
  }
  info.crosses_clocks = info.crosses_clocks || info.wall_clock;
  if (ZonedTyped(type) && !info.TryCountByClock(false)) {
    return false;
  }
  const int64_t unit = name == "epoch"      ? Interval::MICROS_PER_SEC
                       : name == "epoch_ms" ? Interval::MICROS_PER_MSEC
                                            : 1;
  const auto multiple = info.Multiple();
  if (multiple % unit != 0) {
    return false;
  }
  if (name == "epoch") {
    info.Numeric(multiple / unit, EPOCH_SECONDS_LIMIT, false);
  } else if (name == "epoch_ms") {
    info.Numeric(multiple / unit, EPOCH_MILLIS_LIMIT, false);
  } else {
    info.Other();
  }
  return true;
}

bool WrapperAllowed(const Folder& folder, const Expression& expr,
                    idx_t child_index, LeafInfo& info) {
  if (BoundCastExpression::IsCast(expr)) {
    return CastAllowed(downCast<BoundFunctionExpression>(expr), info);
  }
  auto& children = downCast<BoundFunctionExpression>(expr).GetChildren();
  const auto& name = FunctionName(expr);
  const auto& child_type = children[child_index]->GetReturnType();
  if (NameIn(name, {"+", "-", "*"}) && children.size() == 2 &&
      ArithmeticWraps(downCast<BoundFunctionExpression>(expr))) {
    return false;
  }
  if (NameIn(name, {"+", "-", "*", "/", "//"}) && children.size() == 2) {
    return ArithmeticWrapper(folder, expr, name, child_index, child_type, info);
  }
  if (NameIn(name, {"||", "concat"})) {
    info.Other();
    return true;
  }
  if (NameIn(name, {"to_timestamp", "make_timestamp", "make_timestamptz",
                    "epoch_ms"}) &&
      children.size() == 1 && child_type.IsNumeric()) {
    return EpochInverseWrapper(name, info);
  }
  if (NameIn(name, {"epoch", "epoch_ms", "epoch_us", "epoch_ns"}) &&
      children.size() == 1) {
    return EpochWrapper(name, child_type, info);
  }
  return false;
}

class WrappedBucketRewrite : public DelegatingBucketRewrite {
 public:
  WrappedBucketRewrite(std::unique_ptr<BucketRewrite> inner_p,
                       Expression& input_p)
    : DelegatingBucketRewrite(std::move(inner_p)), input(input_p) {}

  idx_t InputIndex() const override { return 0; }
  optional_ptr<Expression> CustomInput() const override { return &input; }

 protected:
  Expression& input;
};

class CompositeBucketRewrite : public WrappedBucketRewrite {
 public:
  CompositeBucketRewrite(ClientContext& context_p,
                         std::unique_ptr<BucketRewrite> inner_p,
                         Expression& input_p, const Expression& group,
                         std::vector<idx_t> path_p, LeafInfo leaf_p,
                         const LeafInfo& info)
    : WrappedBucketRewrite(std::move(inner_p), input_p),
      context(context_p),
      shell(group.Copy()),
      path(std::move(path_p)),
      leaf(std::move(leaf_p)),
      value_limit(info.ValueLimit()),
      crosses_clocks(info.crosses_clocks) {}

  bool TryConstantRange(int64_t& min_bucket,
                        int64_t& max_bucket) const override {
    return inner->TryConstantRange(min_bucket, max_bucket);
  }
  bool TryBucketRange(const BaseStatistics& stats, int64_t& min_bucket,
                      int64_t& max_bucket) override {
    return WrappedBucketRewrite::TryBucketRange(stats, min_bucket,
                                                max_bucket) &&
           double(std::max(std::abs(min_bucket), std::abs(max_bucket))) <=
             value_limit &&
           (!crosses_clocks || KeepsBucketsApart(min_bucket, max_bucket));
  }
  std::unique_ptr<Expression> Unbucket(
    std::unique_ptr<Expression> bucket) const override {
    auto result = shell->Copy();
    Nodes(result).back().get() = inner->Unbucket(std::move(bucket));
    return result;
  }

 private:
  std::vector<std::reference_wrapper<std::unique_ptr<Expression>>> Nodes(
    std::unique_ptr<Expression>& group) const {
    std::vector<std::reference_wrapper<std::unique_ptr<Expression>>> nodes{
      group};
    for (const auto index : path) {
      nodes.emplace_back(BucketRewriteInput(*nodes.back().get(), index));
    }
    return nodes;
  }

  bool TryAddInstants(int64_t bucket, int64_t& first, int64_t& last) const {
    auto group = Unbucket(
      std::make_unique<BoundConstantExpression>(Value::BIGINT(bucket)));
    const auto nodes = Nodes(group);
    for (auto node = nodes.rbegin(); node != nodes.rend(); ++node) {
      Value value;
      if (!TryFoldConstant(context, *node->get(), value) || value.IsNull()) {
        return false;
      }
      if (value.type().id() == LogicalTypeId::TIMESTAMP_TZ) {
        const auto instant = std::clamp(
          value.GetValue<timestamp_tz_t>().value,
          std::numeric_limits<int64_t>::min() + Interval::MICROS_PER_DAY,
          std::numeric_limits<int64_t>::max() - Interval::MICROS_PER_DAY);
        first = std::min(first, instant);
        last = std::max(last, instant);
      }
      node->get() = std::make_unique<BoundConstantExpression>(std::move(value));
    }
    return true;
  }

  bool KeepsBucketsApart(int64_t min_bucket, int64_t max_bucket) const {
    const ICUDateFunc::BindData session(context);
    auto first = std::numeric_limits<int64_t>::max();
    auto last = std::numeric_limits<int64_t>::min();
    if (!session.lut || !TryAddInstants(min_bucket, first, last) ||
        !TryAddInstants(max_bucket, first, last) || first > last) {
      return false;
    }
    auto info = leaf;
    info.offsets = session.lut->Offsets(first - Interval::MICROS_PER_DAY,
                                        last + Interval::MICROS_PER_DAY);
    if (info.wall_clock) {
      info.max_drift = info.offsets.late_midnight;
      info.drift_step = info.offsets.late_midnight;
    }
    const Folder folder(context);
    auto group = shell->Copy();
    const auto nodes = Nodes(group);
    for (idx_t depth = path.size(); depth > 0; depth--) {
      if (!WrapperAllowed(folder, *nodes[depth - 1].get(), path[depth - 1],
                          info)) {
        return false;
      }
    }
    return true;
  }

  ClientContext& context;
  std::unique_ptr<Expression> shell;
  std::vector<idx_t> path;
  LeafInfo leaf;
  double value_limit;
  bool crosses_clocks;
};

struct LabelPart {
  enum class Kind : uint8_t {
    CONSTANT,
    NUMERIC,
    ALPHA,
    MIXED,
  };
  Kind kind = Kind::CONSTANT;
  std::string text;
  optional_ptr<Expression> input;
};

Expression& StripVarcharCasts(Expression& expr) {
  std::reference_wrapper<Expression> current(expr);
  while (BoundCastExpression::IsCast(current.get()) &&
         current.get().GetReturnType().id() == LogicalTypeId::VARCHAR &&
         !BoundCastExpression::IsTryCast(
           downCast<BoundFunctionExpression>(current.get()))) {
    current = *BoundCastExpression::ChildMutable(
      downCast<BoundFunctionExpression>(current.get()));
  }
  return current.get();
}

bool IsConcat(const Expression& expr) {
  return expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
         NameIn(FunctionName(expr), {"||", "concat"});
}

void FlattenConcat(Expression& expr,
                   std::vector<std::reference_wrapper<Expression>>& parts) {
  if (IsConcat(expr)) {
    for (auto& child :
         downCast<BoundFunctionExpression>(expr).GetChildrenMutable()) {
      FlattenConcat(*child, parts);
    }
    return;
  }
  parts.push_back(expr);
}

bool DateInput(const Expression& expr) {
  switch (expr.GetReturnType().id()) {
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
      return true;
    default:
      return false;
  }
}

bool PartFunctionSpecifier(std::string_view name, DatePartSpecifier& part) {
  if (!NameIn(name,
              {"year", "quarter", "month", "week", "day", "hour", "minute",
               "second", "decade", "century", "millennium", "isoyear", "isodow",
               "yearweek", "dayofyear", "dayofweek", "weekofyear"})) {
    return false;
  }
  return TryGetDatePartSpecifier(name, part);
}

bool ClassifyLabelPart(const Folder& folder, Expression& part_expr,
                       DateCoordinates& coordinates, LabelPart& out) {
  auto& expr = StripVarcharCasts(part_expr);
  Value value;
  if (folder.IsNonNullConstant(expr) && folder.TryValue(expr, value)) {
    auto text = value.DefaultTryCastAs(LogicalType::VARCHAR);
    if (!text) {
      return false;
    }
    out.kind = LabelPart::Kind::CONSTANT;
    out.text = StringValue::Get(*text);
    return true;
  }
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  auto& children = downCast<BoundFunctionExpression>(expr).GetChildrenMutable();
  const auto& name = FunctionName(expr);
  DatePartSpecifier part;
  if (name == "strftime" && children.size() == 2) {
    const idx_t constant_index = folder.IsNonNullConstant(*children[0]) ? 0 : 1;
    Value format;
    if (!folder.TryValue(*children[constant_index], format) ||
        format.type().id() != LogicalTypeId::VARCHAR ||
        !coordinates.AddFormat(StringValue::Get(format))) {
      return false;
    }
    out.kind = LabelPart::Kind::MIXED;
    out.input = children[1 - constant_index].get();
  } else if (NameIn(name, {"monthname", "dayname"}) && children.size() == 1) {
    coordinates.AddPart(name == "monthname" ? DatePartSpecifier::MONTH
                                            : DatePartSpecifier::DOW);
    out.kind = LabelPart::Kind::ALPHA;
    out.input = children[0].get();
  } else if (NameIn(name, {"date_part", "datepart", "extract"}) &&
             children.size() == 2) {
    Value part_name;
    if (!folder.TryValue(*children[0], part_name) ||
        part_name.type().id() != LogicalTypeId::VARCHAR ||
        !TryGetDatePartSpecifier(StringValue::Get(part_name), part) ||
        !coordinates.AddPart(part)) {
      return false;
    }
    out.kind = LabelPart::Kind::NUMERIC;
    out.input = children[1].get();
  } else if (children.size() == 1 && PartFunctionSpecifier(name, part)) {
    if (!coordinates.AddPart(part)) {
      return false;
    }
    out.kind = LabelPart::Kind::NUMERIC;
    out.input = children[0].get();
  } else {
    return false;
  }
  return DateInput(*out.input);
}

bool SeparatorFits(const LabelPart& separator, const LabelPart& leaf,
                   bool leaf_before) {
  if (separator.text.empty()) {
    return false;
  }
  const char boundary =
    leaf_before ? separator.text.front() : separator.text.back();
  switch (leaf.kind) {
    case LabelPart::Kind::NUMERIC:
      return !absl::ascii_isdigit(boundary);
    case LabelPart::Kind::ALPHA:
      return !absl::ascii_isalpha(boundary);
    default:
      return !absl::ascii_isalnum(boundary);
  }
}

class DateLabelRewrite : public WrappedBucketRewrite {
 public:
  DateLabelRewrite(ClientContext& context_p,
                   std::unique_ptr<BucketRewrite> inner_p, Expression& input_p,
                   const Expression& group)
    : WrappedBucketRewrite(std::move(inner_p), input_p),
      context(context_p),
      template_input(input_p.Copy()),
      shell(group.Copy()) {}

  std::unique_ptr<Expression> Unbucket(
    std::unique_ptr<Expression> bucket) const override {
    return RebuildShell(context, *shell, *template_input,
                        inner->Unbucket(std::move(bucket)));
  }

 private:
  ClientContext& context;
  std::unique_ptr<Expression> template_input;
  std::unique_ptr<Expression> shell;
};

std::unique_ptr<BucketRewrite> CoordinateBucketRewrite(
  ClientContext& context, Expression& group, Expression& input,
  DatePartSpecifier period);

std::unique_ptr<BucketRewrite> TryDateLabel(const Folder& folder,
                                            Expression& group) {
  if (!IsConcat(group) &&
      group.GetReturnType().id() != LogicalTypeId::VARCHAR) {
    return nullptr;
  }
  std::vector<std::reference_wrapper<Expression>> flat;
  FlattenConcat(group, flat);
  std::vector<LabelPart> parts;
  DateCoordinates coordinates;
  optional_ptr<Expression> input;
  for (auto& part_expr : flat) {
    LabelPart part;
    if (!ClassifyLabelPart(folder, part_expr.get(), coordinates, part)) {
      return nullptr;
    }
    if (part.input) {
      if (input && !input->Equals(*part.input)) {
        return nullptr;
      }
      input = part.input;
    }
    parts.push_back(std::move(part));
  }
  if (!input || coordinates.two_digit_year) {
    return nullptr;
  }
  for (idx_t i = 0; i + 1 < parts.size(); i++) {
    const bool leaf = parts[i].kind != LabelPart::Kind::CONSTANT;
    const bool next_leaf = parts[i + 1].kind != LabelPart::Kind::CONSTANT;
    if (leaf && next_leaf) {
      return nullptr;
    }
    if (leaf && i + 2 < parts.size() &&
        parts[i + 2].kind != LabelPart::Kind::CONSTANT &&
        (!SeparatorFits(parts[i + 1], parts[i], true) ||
         !SeparatorFits(parts[i + 1], parts[i + 2], false))) {
      return nullptr;
    }
  }
  DatePartSpecifier part;
  if (!coordinates.TryResolve(
        input->GetReturnType().id() == LogicalTypeId::DATE, part)) {
    return nullptr;
  }
  return CoordinateBucketRewrite(folder.context, group, *input, part);
}

bool DatePartGroup(ClientContext& context, Expression& group,
                   DateCoordinates& coordinates,
                   optional_ptr<Expression>& input) {
  Folder folder(context);
  LabelPart part;
  if (!ClassifyLabelPart(folder, group, coordinates, part) ||
      part.kind == LabelPart::Kind::CONSTANT || !part.input) {
    return false;
  }
  input = part.input;
  return true;
}

std::unique_ptr<BucketRewrite> CoordinateBucketRewrite(
  ClientContext& context, Expression& group, Expression& input,
  DatePartSpecifier period) {
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.push_back(std::make_unique<BoundConstantExpression>(
    Value(DateTruncPartName(period))));
  arguments.push_back(input.Copy());
  ErrorData error;
  auto truncation = FunctionBinder(context).BindScalarFunction(
    "date_trunc", std::move(arguments), error);
  if (!truncation ||
      truncation->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  auto inner = GetHookedBucketRewrite(context, *truncation);
  if (!inner) {
    return nullptr;
  }
  if (auto local = inner->TryLocalTime()) {
    inner = std::move(local);
  }
  return std::make_unique<DateLabelRewrite>(context, std::move(inner), input,
                                            group);
}

std::unique_ptr<BucketRewrite> TryTimeOfDayCast(const Folder& folder,
                                                Expression& group) {
  if (!BoundCastExpression::IsCast(group)) {
    return nullptr;
  }
  auto& cast = downCast<BoundFunctionExpression>(group);
  if (BoundCastExpression::IsTryCast(cast) ||
      cast.GetReturnType().id() != LogicalTypeId::TIME) {
    return nullptr;
  }
  auto& inner = *BoundCastExpression::ChildMutable(cast);
  auto inner_rewrite = GetHookedBucketRewrite(folder.context, inner);
  if (!inner_rewrite) {
    return nullptr;
  }
  auto& input = *BucketRewriteInput(inner, inner_rewrite->InputIndex());
  return inner_rewrite->TryTimeOfDay(folder.context, input);
}

struct Candidate {
  Leaf leaf;
  LeafInfo info;
  std::vector<idx_t> path;
};

void CollectLeaves(const Folder& folder, Expression& expr,
                   std::vector<idx_t>& path, idx_t depth,
                   std::vector<Candidate>& out) {
  Leaf leaf;
  if (TryLeaf(folder, expr, leaf)) {
    Candidate candidate;
    candidate.info = leaf.info;
    candidate.leaf = std::move(leaf);
    candidate.path = path;
    out.push_back(std::move(candidate));
  }
  if (depth >= MAX_WRAPPER_DEPTH) {
    return;
  }
  idx_t index = 0;
  auto child = SingleNonConstantChild(folder, expr, index);
  if (!child) {
    return;
  }
  path.push_back(index);
  const auto before = out.size();
  CollectLeaves(folder, *child, path, depth + 1, out);
  path.pop_back();
  for (idx_t i = before; i < out.size();) {
    if (WrapperAllowed(folder, expr, index, out[i].info)) {
      i++;
    } else {
      out.erase(out.begin() + NumericCast<int64_t>(i));
    }
  }
}

}  // namespace

std::vector<std::unique_ptr<BucketRewrite>> CompositeBucketRewrites(
  ClientContext& context, Expression& group) {
  std::vector<std::unique_ptr<BucketRewrite>> result;
  Folder folder(context);
  if (auto numeric = TryNumericLeaf(folder, group)) {
    result.push_back(std::move(numeric));
  }
  if (auto kase = TryCaseLeaf(folder, group)) {
    result.push_back(std::move(kase));
  }
  idx_t index = 0;
  auto child = SingleNonConstantChild(folder, group, index);
  if (child) {
    std::vector<idx_t> path;
    path.push_back(index);
    std::vector<Candidate> candidates;
    CollectLeaves(folder, *child, path, 1, candidates);
    for (auto& candidate : candidates) {
      if (WrapperAllowed(folder, group, index, candidate.info)) {
        result.push_back(std::make_unique<CompositeBucketRewrite>(
          context, std::move(candidate.leaf.rewrite), *candidate.leaf.input,
          group, std::move(candidate.path), std::move(candidate.leaf.info),
          candidate.info));
      }
    }
  }
  if (auto label = TryDateLabel(folder, group)) {
    result.push_back(std::move(label));
  }
  if (auto time_cast = TryTimeOfDayCast(folder, group)) {
    result.push_back(std::move(time_cast));
  }
  return result;
}

std::vector<std::unique_ptr<BucketRewrite>> CoordinateBucketRewrites(
  ClientContext& context,
  std::span<const std::reference_wrapper<Expression>> groups) {
  struct CoordinateSet {
    optional_ptr<Expression> input;
    DateCoordinates coordinates;
    std::vector<std::pair<idx_t, std::reference_wrapper<Expression>>> members;
  };
  std::vector<CoordinateSet> sets;
  for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
    DateCoordinates probe;
    optional_ptr<Expression> input;
    if (!DatePartGroup(context, groups[group_idx], probe, input)) {
      continue;
    }
    optional_ptr<CoordinateSet> set;
    for (auto& candidate : sets) {
      if (candidate.input->Equals(*input)) {
        set = &candidate;
        break;
      }
    }
    if (!set) {
      sets.emplace_back();
      set = &sets.back();
      set->input = input;
    }
    if (DatePartGroup(context, groups[group_idx], set->coordinates, input)) {
      set->members.emplace_back(group_idx, *input);
    }
  }
  std::vector<std::unique_ptr<BucketRewrite>> rewrites(groups.size());
  for (auto& set : sets) {
    DatePartSpecifier period;
    if (set.members.size() < 2 || set.coordinates.two_digit_year ||
        set.input->GetReturnType().id() == LogicalTypeId::DATE ||
        !set.coordinates.TryResolve(false, period)) {
      continue;
    }
    for (auto& [member, input] : set.members) {
      rewrites[member] =
        CoordinateBucketRewrite(context, groups[member], input, period);
    }
  }
  return rewrites;
}

}  // namespace duckdb
