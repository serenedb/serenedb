////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/optimizer/rule/monotone_preimage.hpp"

#include "iresearch/common/types/date.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/common/value_operations/value_operations.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/arg_properties.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/optimizer/matcher/expression_matcher.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

MonotonePreimageRule::MonotonePreimageRule() {
  // match a comparison between a foldable constant and a unary function of some
  // expression
  auto op = std::make_unique<ComparisonExpressionMatcher>();
  op->policy = SetMatcher::Policy::UNORDERED;
  op->matchers.push_back(std::make_unique<FoldableConstantMatcher>());
  auto func = std::make_unique<FunctionExpressionMatcher>(std::nullopt);
  func->matchers.push_back(std::make_unique<ExpressionMatcher>());
  func->policy = SetMatcher::Policy::ORDERED;
  op->matchers.push_back(std::move(func));
  root = std::move(op);
}

//! Finite, midpoint-overflow-safe integer domain of an exact-ordered column
//! type.
static bool GetFiniteDomain(const LogicalType& type, int64_t& lo, int64_t& hi,
                            bool& has_infinity) {
  has_infinity = false;
  switch (type.id()) {
    case LogicalTypeId::TINYINT:
      lo = std::numeric_limits<int8_t>::min();
      hi = std::numeric_limits<int8_t>::max();
      return true;
    case LogicalTypeId::SMALLINT:
      lo = std::numeric_limits<int16_t>::min();
      hi = std::numeric_limits<int16_t>::max();
      return true;
    case LogicalTypeId::INTEGER:
      lo = std::numeric_limits<int32_t>::min();
      hi = std::numeric_limits<int32_t>::max();
      return true;
    case LogicalTypeId::DATE:
      // exclude the ±infinity sentinels so bisection stays inside the finite,
      // totally-ordered range
      lo = int64_t(date_t::ninfinity().days) + 1;
      hi = int64_t(date_t::infinity().days) - 1;
      has_infinity = true;
      return true;
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
      // the ±infinity sentinels keep the finite domain bounded away from
      // INT64_MIN/MAX, so the never-true sentinels (hi+1 / lo-1) in the
      // bisection can't overflow
      lo = timestamp_t::ninfinity().value + 1;
      hi = timestamp_t::infinity().value - 1;
      has_infinity = true;
      return true;
    default:
      // BIGINT's full int64 domain would overflow the never-true bisection
      // sentinels, other timestamp resolutions and HUGEINT need a wider
      // midpoint, and floating types are only monotone up to rounding: all left
      // to a later extension.
      return false;
  }
}

//! Evaluate f at the probe value with internal representation `i`, returning
//! false if the result is NULL or the evaluation fails (e.g. a domain error) -
//! in which case the rewrite must bail.
static bool EvalFunc(ClientContext& context,
                     const BoundFunctionExpression& func,
                     const LogicalType& col_type, int64_t i, Value& out) {
  auto clone = func.Copy();
  auto& clone_func = downCast<BoundFunctionExpression>(*clone);
  clone_func.GetChildrenMutable()[0] =
    std::make_unique<BoundConstantExpression>(Value::Numeric(col_type, i));
  return ExpressionExecutor::TryEvaluateFoldable(context, clone_func, out) &&
         !out.IsNull();
}

//! Midpoint of [l, h] (l <= h) that never overflows, even on the full int64
//! domain where l + h or h - l would.
static int64_t SafeMidpoint(int64_t l, int64_t h) {
  return l + static_cast<int64_t>(
               (static_cast<uint64_t>(h) - static_cast<uint64_t>(l)) / 2);
}

//! First index in [lo, hi] where `pred` becomes true, assuming pred is false on
//! a prefix and true on a suffix. Returns hi+1 if never true. Sets ok=false if
//! any probe cannot be evaluated.
template<typename PRED>
static int64_t FirstTrueSuffix(PRED pred, int64_t lo, int64_t hi, bool& ok) {
  bool v;
  if (!pred(hi, v, ok) || !ok) {
    return 0;
  }
  if (!v) {
    return hi + 1;
  }
  if (!pred(lo, v, ok) || !ok) {
    return 0;
  }
  if (v) {
    return lo;
  }
  int64_t l = lo, h = hi;  // pred(l) false, pred(h) true
  while (static_cast<uint64_t>(h) - static_cast<uint64_t>(l) > 1) {
    int64_t mid = SafeMidpoint(l, h);
    if (!pred(mid, v, ok) || !ok) {
      return 0;
    }
    if (v) {
      h = mid;
    } else {
      l = mid;
    }
  }
  return h;
}

//! Last index in [lo, hi] where `pred` is true, assuming pred is true on a
//! prefix and false on a suffix. Returns lo-1 if never true.
template<typename PRED>
static int64_t LastTruePrefix(PRED pred, int64_t lo, int64_t hi, bool& ok) {
  bool v;
  if (!pred(lo, v, ok) || !ok) {
    return 0;
  }
  if (!v) {
    return lo - 1;
  }
  if (!pred(hi, v, ok) || !ok) {
    return 0;
  }
  if (v) {
    return hi;
  }
  int64_t l = lo, h = hi;  // pred(l) true, pred(h) false
  while (static_cast<uint64_t>(h) - static_cast<uint64_t>(l) > 1) {
    int64_t mid = SafeMidpoint(l, h);
    if (!pred(mid, v, ok) || !ok) {
      return 0;
    }
    if (v) {
      l = mid;
    } else {
      h = mid;
    }
  }
  return l;
}

static std::unique_ptr<Expression> MakeColComparison(
  ExpressionType type, const BoundColumnRefExpression& col,
  const LogicalType& col_type, int64_t bound) {
  return BoundComparisonExpression::Create(
    type, col.Copy(),
    std::make_unique<BoundConstantExpression>(Value::Numeric(col_type, bound)));
}

std::unique_ptr<Expression> MonotonePreimageRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  std::vector<std::reference_wrapper<Expression>>& bindings, bool& changes_made,
  bool is_root) const {
  auto& comparison = downCast<BoundFunctionExpression>(bindings[0].get());
  auto& constant_expr = bindings[1].get();
  auto& func = downCast<BoundFunctionExpression>(bindings[2].get());

  // the matched function must be a monotone, deterministic unary function of a
  // bare column
  if (func.GetChildren().size() != 1 || !func.Function().HasArgProperties() ||
      func.Function().GetStability() != FunctionStability::CONSISTENT) {
    return nullptr;
  }
  auto m = func.Function().GetArgProperties(0).monotonicity;
  const bool above_zero = m == Monotonicity::NON_DECREASING_ABOVE_ZERO;
  if (above_zero) {
    m = Monotonicity::NON_DECREASING;
  }
  if (!IsKnownMonotonic(m) || m == Monotonicity::CONSTANT) {
    return nullptr;
  }
  if (func.GetChildren()[0]->GetExpressionClass() !=
      ExpressionClass::BOUND_COLUMN_REF) {
    return nullptr;
  }
  auto& col = downCast<BoundColumnRefExpression>(*func.GetChildren()[0]);
  auto& col_type = col.GetReturnType();

  int64_t dom_lo, dom_hi;
  bool has_infinity;
  if (!GetFiniteDomain(col_type, dom_lo, dom_hi, has_infinity)) {
    return nullptr;
  }
  // Infinity sentinels can make date/time functions return NULL for non-NULL
  // inputs.
  if (has_infinity &&
      (!is_root || op.type != LogicalOperatorType::LOGICAL_FILTER)) {
    return nullptr;
  }

  // evaluate the constant and cast it to the function's return type for the
  // corner comparisons
  Value c;
  if (!ExpressionExecutor::TryEvaluateFoldable(rewriter.context, constant_expr,
                                               c) ||
      c.IsNull()) {
    return nullptr;
  }
  if (c.type() != func.GetReturnType()) {
    auto cast = c.DefaultTryCastAs(func.GetReturnType());
    if (!cast) {
      return nullptr;
    }
    c = std::move(*cast);
  }
  if (above_zero && c <= Value::Numeric(c.type(), 0)) {
    return nullptr;
  }

  // normalize the comparison so the function is on the left: f(col) OP c
  const bool func_is_left =
    RefersToSameObject(*comparison.GetChildren()[0], func);
  auto cmp = comparison.GetExpressionType();
  if (!func_is_left) {
    cmp = FlipComparisonExpression(cmp);
  }
  switch (cmp) {
    case ExpressionType::COMPARE_EQUAL:
    case ExpressionType::COMPARE_LESSTHAN:
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
    case ExpressionType::COMPARE_GREATERTHAN:
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      break;
    default:
      return nullptr;
  }

  auto& context = rewriter.context;
  bool ok = true;
  auto ge = [&](int64_t i, bool& v, bool& okref) {
    Value fv;
    if (!EvalFunc(context, func, col_type, i, fv)) {
      okref = false;
      return false;
    }
    v = ValueOperations::GreaterThanEquals(fv, c);
    return true;
  };
  auto gt = [&](int64_t i, bool& v, bool& okref) {
    Value fv;
    if (!EvalFunc(context, func, col_type, i, fv)) {
      okref = false;
      return false;
    }
    v = ValueOperations::GreaterThan(fv, c);
    return true;
  };

  // only search for the boundary/boundaries this operator actually uses: >= and
  // < need the f>=c crossover, > and <= need the f>c crossover, and = needs
  // both.
  const bool need_ge = cmp == ExpressionType::COMPARE_GREATERTHANOREQUALTO ||
                       cmp == ExpressionType::COMPARE_LESSTHAN ||
                       cmp == ExpressionType::COMPARE_EQUAL;
  const bool need_gt = cmp == ExpressionType::COMPARE_GREATERTHAN ||
                       cmp == ExpressionType::COMPARE_LESSTHANOREQUALTO ||
                       cmp == ExpressionType::COMPARE_EQUAL;

  // [a, b] is the inclusive internal-integer preimage interval (clamped to the
  // finite domain)
  int64_t a, b;
  if (IsMonotonicIncreasing(m)) {
    int64_t x_ge = need_ge ? FirstTrueSuffix(ge, dom_lo, dom_hi, ok) : 0;
    int64_t x_gt = need_gt ? FirstTrueSuffix(gt, dom_lo, dom_hi, ok) : 0;
    if (!ok) {
      return nullptr;
    }
    switch (cmp) {
      case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
        a = x_ge;
        b = dom_hi;
        break;
      case ExpressionType::COMPARE_GREATERTHAN:
        a = x_gt;
        b = dom_hi;
        break;
      case ExpressionType::COMPARE_LESSTHAN:
        a = dom_lo;
        b = x_ge - 1;
        break;
      case ExpressionType::COMPARE_LESSTHANOREQUALTO:
        a = dom_lo;
        b = x_gt - 1;
        break;
      default:  // EQUAL
        a = x_ge;
        b = x_gt - 1;
        break;
    }
  } else {
    int64_t y_ge = need_ge ? LastTruePrefix(ge, dom_lo, dom_hi, ok) : 0;
    int64_t y_gt = need_gt ? LastTruePrefix(gt, dom_lo, dom_hi, ok) : 0;
    if (!ok) {
      return nullptr;
    }
    switch (cmp) {
      case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
        a = dom_lo;
        b = y_ge;
        break;
      case ExpressionType::COMPARE_GREATERTHAN:
        a = dom_lo;
        b = y_gt;
        break;
      case ExpressionType::COMPARE_LESSTHAN:
        a = y_ge + 1;
        b = dom_hi;
        break;
      case ExpressionType::COMPARE_LESSTHANOREQUALTO:
        a = y_gt + 1;
        b = dom_hi;
        break;
      default:  // EQUAL
        a = y_gt + 1;
        b = y_ge;
        break;
    }
  }

  // clamp to the finite domain
  a = std::max<int64_t>(a, dom_lo);
  b = std::min<int64_t>(b, dom_hi);

  if (a > b) {
    // empty preimage. On types with ±infinity, f(±inf) is NULL (not false), so
    // returning a plain constant would mishandle those rows - bail instead.
    if (has_infinity) {
      return nullptr;
    }
    return ExpressionRewriter::ConstantOrNull(rewriter.context, col.Copy(),
                                              Value::BOOLEAN(false));
  }

  // emit finite-domain bounds. On infinity types both bounds are always kept so
  // ±infinity (whose f is NULL) is excluded by construction; on infinity-free
  // types a trivial bound is dropped.
  const bool need_lower = a > dom_lo || has_infinity;
  const bool need_upper = b < dom_hi || has_infinity;
  if (!need_lower && !need_upper) {
    return nullptr;  // no narrowing
  }
  std::unique_ptr<Expression> lower;
  std::unique_ptr<Expression> upper;
  if (need_lower) {
    lower = MakeColComparison(ExpressionType::COMPARE_GREATERTHANOREQUALTO, col,
                              col_type, a);
  }
  if (need_upper) {
    upper = MakeColComparison(ExpressionType::COMPARE_LESSTHANOREQUALTO, col,
                              col_type, b);
  }
  if (lower && upper) {
    return std::make_unique<BoundConjunctionExpression>(
      ExpressionType::CONJUNCTION_AND, std::move(lower), std::move(upper));
  }
  return lower ? std::move(lower) : std::move(upper);
}

}  // namespace duckdb
