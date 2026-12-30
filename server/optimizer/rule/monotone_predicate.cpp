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

#include "server/optimizer/rule/monotone_predicate.hpp"

#include <absl/algorithm/container.h>

#include <cmath>
#include <cstring>
#include <numeric>
#include <optional>

#include "iresearch/types/date_part_specifier.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/cache.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/optimizer/compressed_materialization/bucket_composition.hpp"
#include "server/optimizer/expression_rewriter.hpp"
#include "server/planner/expression/between.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace duckdb {

MonotonePredicateRule::zone_transitions_t
  MonotonePredicateRule::zone_transitions = nullptr;

namespace {

constexpr int64_t TRANSITION_MARGIN = 2 * Interval::MICROS_PER_DAY;
constexpr int64_t KEY_IN_RANGE = 0;

struct Domain {
  LogicalType type;
  bool valid = false;
  bool has_infinity = false;
  bool has_key_below_infinity = false;
  bool floating = false;
  int64_t min_key = 0;
  int64_t max_key = 0;

  static int64_t DoubleKey(double value) {
    int64_t bits;
    memcpy(&bits, &value, sizeof(bits));
    return bits < 0 ? bits ^ std::numeric_limits<int64_t>::max() : bits;
  }

  static double KeyDouble(int64_t key) {
    const int64_t bits =
      key < 0 ? key ^ std::numeric_limits<int64_t>::max() : key;
    double value;
    memcpy(&value, &bits, sizeof(value));
    return value;
  }

  static Domain For(const LogicalType& type) {
    Domain domain;
    domain.type = type;
    switch (type.id()) {
      case LogicalTypeId::TINYINT:
      case LogicalTypeId::SMALLINT:
      case LogicalTypeId::INTEGER:
      case LogicalTypeId::BIGINT:
      case LogicalTypeId::UTINYINT:
      case LogicalTypeId::USMALLINT:
      case LogicalTypeId::UINTEGER:
      case LogicalTypeId::DATE:
      case LogicalTypeId::TIMESTAMP:
      case LogicalTypeId::TIMESTAMP_SEC:
      case LogicalTypeId::TIMESTAMP_MS:
      case LogicalTypeId::TIMESTAMP_NS:
      case LogicalTypeId::TIMESTAMP_TZ:
        domain.valid = true;
        break;
      case LogicalTypeId::DOUBLE:
        domain.valid = true;
        domain.floating = true;
        break;
      default:
        return domain;
    }
    domain.has_infinity = type.IsTemporal() || domain.floating;
    domain.has_key_below_infinity = type.id() == LogicalTypeId::TIMESTAMP_NS;
    domain.min_key = domain.Key(Value::MinimumValue(type));
    domain.max_key = domain.Key(Value::MaximumValue(type));
    return domain;
  }

  int64_t Key(const Value& value) const {
    if (floating) {
      return DoubleKey(value.GetValueUnsafe<double>());
    }
    return Hugeint::Cast<int64_t>(IntegralValue::Get(value));
  }

  Value ToValue(int64_t key) const {
    return (floating ? Value::DOUBLE(KeyDouble(key))
                     : Value::Numeric(type, key))
      .WithType(type);
  }
};

enum class InfinityRule : uint8_t {
  PRESERVED,
  NULLED,
};

struct Chain {
  std::reference_wrapper<Expression> root;
  std::reference_wrapper<Expression> input;
  std::vector<idx_t> path;
  std::vector<std::string> zones;
  InfinityRule infinity = InfinityRule::PRESERVED;
  bool folds = false;

  explicit Chain(Expression& expr) : root(expr), input(expr) {}
};

enum class OrderRule : uint8_t {
  ALWAYS,
  GREGORIAN_YEARS,
  AS_DECLARED,
  FIXED_UNITS,
};

struct MonotoneFunction {
  std::string_view name;
  idx_t input_index;
  idx_t min_arguments;
  idx_t max_arguments;
  InfinityRule infinity;
  OrderRule order = OrderRule::ALWAYS;
};

bool KeepsOrder(const BoundFunctionExpression& func, idx_t argument) {
  return IsMonotonicIncreasing(
    func.Function().GetArgProperties(argument).monotonicity);
}

constexpr MonotoneFunction MONOTONE_FUNCTIONS[] = {
  {"date_trunc", 1, 2, std::numeric_limits<idx_t>::max(),
   InfinityRule::PRESERVED, OrderRule::FIXED_UNITS},
  {"date_bin", 1, 2, std::numeric_limits<idx_t>::max(),
   InfinityRule::PRESERVED},
  {"time_bucket", 1, 2, 4, InfinityRule::PRESERVED, OrderRule::AS_DECLARED},
  {"last_day", 0, 1, 1, InfinityRule::NULLED},
  {"epoch", 0, 1, 1, InfinityRule::NULLED},
  {"epoch_ms", 0, 1, 1, InfinityRule::NULLED},
  {"epoch_us", 0, 1, 1, InfinityRule::NULLED},
  {"epoch_ns", 0, 1, 1, InfinityRule::NULLED},
  {"year", 0, 1, 1, InfinityRule::NULLED, OrderRule::GREGORIAN_YEARS},
  {"isoyear", 0, 1, 1, InfinityRule::NULLED, OrderRule::GREGORIAN_YEARS},
  {"decade", 0, 1, 1, InfinityRule::NULLED, OrderRule::GREGORIAN_YEARS},
  {"century", 0, 1, 1, InfinityRule::NULLED, OrderRule::GREGORIAN_YEARS},
  {"millennium", 0, 1, 1, InfinityRule::NULLED, OrderRule::GREGORIAN_YEARS},
};

bool IsGregorian(const BoundFunctionExpression& func, const Expression& input) {
  return input.GetReturnType().id() != LogicalTypeId::TIMESTAMP_TZ ||
         downCast<ICUDateFunc::BindData>(*func.BindInfo()).IsGregorian();
}

DatePartSpecifier ConstantPart(const Expression& expr) {
  auto part = DatePartSpecifier::INVALID;
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
    const auto& value = downCast<BoundConstantExpression>(expr).GetValue();
    if (!value.IsNull() && value.type().id() == LogicalTypeId::VARCHAR) {
      TryGetDatePartSpecifier(StringValue::Get(value), part);
    }
  }
  return part;
}

bool TruncatesInOrder(const BoundFunctionExpression& func) {
  auto& children = func.GetChildren();
  const auto part = ConstantPart(*children[0]);
  if (part == DatePartSpecifier::INVALID || part == DatePartSpecifier::ERA) {
    return false;
  }
  if (children[1]->GetReturnType().id() != LogicalTypeId::TIMESTAMP_TZ) {
    return true;
  }
  const auto& zone = downCast<ICUDateFunc::BindData>(*func.BindInfo()).zone;
  return !ICUDateFunc::IsCalendarUnit(zone.get(), part);
}

bool KeepsOrder(const BoundFunctionExpression& func,
                const MonotoneFunction& known) {
  switch (known.order) {
    case OrderRule::ALWAYS:
      return true;
    case OrderRule::GREGORIAN_YEARS:
      return IsGregorian(func, *func.GetChildren()[known.input_index]);
    case OrderRule::AS_DECLARED:
      return KeepsOrder(func, known.input_index);
    case OrderRule::FIXED_UNITS:
      return TruncatesInOrder(func);
  }
}

bool MonotoneDatePart(const Expression& part, bool gregorian) {
  switch (ConstantPart(part)) {
    case DatePartSpecifier::YEAR:
    case DatePartSpecifier::ISOYEAR:
    case DatePartSpecifier::DECADE:
    case DatePartSpecifier::CENTURY:
    case DatePartSpecifier::MILLENNIUM:
      return gregorian;
    case DatePartSpecifier::EPOCH:
      return true;
    default:
      return false;
  }
}

optional_idx ArithmeticInput(const BoundFunctionExpression& func,
                             bool allow_constant_left, bool positive,
                             bool integral_handled_elsewhere) {
  auto& children = func.GetChildren();
  if (children.size() != 2) {
    return optional_idx();
  }
  const idx_t input = children[0]->IsFoldable() ? 1 : 0;
  auto& constant = *children[1 - input];
  if (children[input]->IsFoldable() || !constant.IsFoldable() ||
      (input == 1 && !allow_constant_left) ||
      constant.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
    return optional_idx();
  }
  const auto& value = downCast<BoundConstantExpression>(constant).GetValue();
  if (value.IsNull()) {
    return optional_idx();
  }
  const auto& input_type = children[input]->GetReturnType();
  if (integral_handled_elsewhere && input_type.IsIntegral() &&
      value.type().IsIntegral()) {
    return optional_idx();
  }
  if (positive) {
    const bool positive_constant =
      value.type().IsNumeric() && value > Value::Numeric(value.type(), 0);
    return positive_constant ? optional_idx(input) : optional_idx();
  }
  if (value.type().id() == LogicalTypeId::INTERVAL) {
    return KeepsOrder(func, input) ? optional_idx(input) : optional_idx();
  }
  return value.type().IsNumeric() ? optional_idx(input) : optional_idx();
}

bool CastAllowed(const LogicalType& from, const LogicalType& to) {
  const auto f = from.id();
  const auto t = to.id();
  if (from.IsIntegral() && (to.IsIntegral() || t == LogicalTypeId::DOUBLE)) {
    return GetTypeIdSize(from.InternalType()) <
             GetTypeIdSize(to.InternalType()) ||
           t == LogicalTypeId::DOUBLE;
  }
  switch (f) {
    case LogicalTypeId::DATE:
      return t == LogicalTypeId::TIMESTAMP || t == LogicalTypeId::TIMESTAMP_TZ;
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_NS:
      return t == LogicalTypeId::DATE || t == LogicalTypeId::TIMESTAMP ||
             t == LogicalTypeId::TIMESTAMP_SEC ||
             t == LogicalTypeId::TIMESTAMP_MS ||
             t == LogicalTypeId::TIMESTAMP_NS;
    case LogicalTypeId::TIMESTAMP_TZ:
      return t == LogicalTypeId::DATE;
    default:
      return false;
  }
}

bool OthersFoldable(const std::vector<std::unique_ptr<Expression>>& children,
                    idx_t input_index) {
  for (idx_t i = 0; i < children.size(); i++) {
    if (i != input_index && !children[i]->IsFoldable()) {
      return false;
    }
  }
  return true;
}

bool AddZones(const std::vector<std::unique_ptr<Expression>>& children,
              idx_t input_index, std::vector<std::string>& zones) {
  for (idx_t i = input_index + 1; i < children.size(); i++) {
    if (children[i]->GetReturnType().id() != LogicalTypeId::VARCHAR) {
      continue;
    }
    if (children[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
      return false;
    }
    const auto& zone =
      downCast<BoundConstantExpression>(*children[i]).GetValue();
    if (zone.IsNull()) {
      return false;
    }
    zones.push_back(StringValue::Get(zone));
  }
  return true;
}

optional_idx StepInput(const Expression& expr, InfinityRule& infinity,
                       bool& folds, std::vector<std::string>& zones) {
  const auto function_step = [&folds](optional_idx index) {
    folds = folds || index.IsValid();
    return index;
  };
  if (BoundCastExpression::IsCast(expr)) {
    auto& cast = downCast<BoundFunctionExpression>(expr);
    auto& child = BoundCastExpression::Child(cast);
    if (BoundCastExpression::IsTryCast(cast) ||
        !CastAllowed(child.GetReturnType(), cast.GetReturnType())) {
      return optional_idx();
    }
    folds = folds || GetTypeIdSize(cast.GetReturnType().InternalType()) <
                       GetTypeIdSize(child.GetReturnType().InternalType());
    return optional_idx(0);
  }
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return optional_idx();
  }
  auto& func = downCast<BoundFunctionExpression>(expr);
  auto& children = func.GetChildren();
  const auto name = func.Function().GetPrimaryName();
  auto monotone = absl::c_find_if(
    MONOTONE_FUNCTIONS,
    [&](const MonotoneFunction& entry) { return name == entry.name; });
  if (monotone != std::end(MONOTONE_FUNCTIONS)) {
    if (children.size() < monotone->min_arguments ||
        children.size() > monotone->max_arguments ||
        !OthersFoldable(children, monotone->input_index) ||
        !KeepsOrder(func, *monotone)) {
      return optional_idx();
    }
    if (!AddZones(children, monotone->input_index, zones)) {
      return optional_idx();
    }
    infinity = monotone->infinity;
    return function_step(optional_idx(monotone->input_index));
  }
  if (name == "date_part") {
    if (children.size() != 2 ||
        !MonotoneDatePart(*children[0], IsGregorian(func, *children[1]))) {
      return optional_idx();
    }
    infinity = InfinityRule::NULLED;
    return function_step(optional_idx(1));
  }
  if (NameIn(name, {"floor", "ceil", "trunc", "round"})) {
    if (children.empty() || children.size() > 2 ||
        !OthersFoldable(children, 0)) {
      return optional_idx();
    }
    if (children.size() == 2 && !children[0]->GetReturnType().IsIntegral()) {
      return optional_idx();
    }
    return function_step(optional_idx(0));
  }
  if (name == "+") {
    return function_step(ArithmeticInput(func, true, false, true));
  }
  if (name == "-") {
    return function_step(ArithmeticInput(func, false, false, true));
  }
  if (name == "*") {
    return function_step(ArithmeticInput(func, true, true, true));
  }
  if (NameIn(name, {"/", "//"})) {
    return function_step(ArithmeticInput(func, false, true, false));
  }
  return optional_idx();
}

bool Analyse(Expression& expr, Chain& chain) {
  std::reference_wrapper<Expression> current(expr);
  while (true) {
    InfinityRule infinity = InfinityRule::PRESERVED;
    auto index = StepInput(current.get(), infinity, chain.folds, chain.zones);
    if (!index.IsValid()) {
      break;
    }
    chain.infinity = std::max(chain.infinity, infinity);
    chain.path.push_back(index.GetIndex());
    current = *BucketRewriteInput(current.get(), index.GetIndex());
  }
  if (chain.path.empty()) {
    return false;
  }
  chain.input = current;
  return true;
}

enum class Outcome : uint8_t {
  VALUE,
  OUT_OF_RANGE,
  UNKNOWN,
};

class Evaluator {
 public:
  Evaluator(ClientContext& context, const Chain& chain, const Domain& domain)
    : domain(domain),
      expression(chain.root.get().Copy()),
      result(expression->GetReturnType()) {
    std::reference_wrapper<std::unique_ptr<Expression>> slot(expression);
    for (auto index : chain.path) {
      slot = BucketRewriteInput(*slot.get(), index);
    }
    slot.get() = std::make_unique<BoundReferenceExpression>(domain.type, 0);
    executor = std::make_unique<ExpressionExecutor>(context, *expression);
    input.Initialize(Allocator::Get(context),
                     std::vector<LogicalType>{domain.type});
  }

  const LogicalType& ResultType() const { return expression->GetReturnType(); }

  Outcome Evaluate(const std::vector<int64_t>& keys, std::vector<Value>& out) {
    out.clear();
    try {
      idx_t offset = 0;
      while (offset < keys.size()) {
        const idx_t count =
          std::min<idx_t>(keys.size() - offset, STANDARD_VECTOR_SIZE);
        input.Reset();
        input.SetCardinalityUnsafe(count);
        for (idx_t i = 0; i < count; i++) {
          input.data[0].SetValue(i, domain.ToValue(keys[offset + i]));
        }
        result.ResetFromCache(result_cache);
        executor->ExecuteExpression(input, result);
        for (idx_t i = 0; i < count; i++) {
          auto value = result.GetValue(i);
          if (value.IsNull()) {
            return Outcome::UNKNOWN;
          }
          out.push_back(std::move(value));
        }
        offset += count;
      }
    } catch (const OutOfRangeException&) {
      return Outcome::OUT_OF_RANGE;
    } catch (const ConversionException&) {
      return Outcome::OUT_OF_RANGE;
    } catch (...) {
      return Outcome::UNKNOWN;
    }
    return Outcome::VALUE;
  }

  Outcome Evaluate(int64_t key, Value& out) {
    single_key.assign(1, key);
    const auto outcome = Evaluate(single_key, single_value);
    if (outcome == Outcome::VALUE) {
      out = std::move(single_value[0]);
    }
    return outcome;
  }

 private:
  const Domain& domain;
  std::unique_ptr<Expression> expression;
  std::unique_ptr<ExpressionExecutor> executor;
  DataChunk input;
  Vector result;
  VectorCache result_cache{Allocator::DefaultAllocator(), result.GetType()};
  std::vector<int64_t> single_key;
  std::vector<Value> single_value;
};

struct Boundary {
  bool known = true;
  bool found = false;
  bool none = false;
  int64_t key = 0;
};

template<typename PRED>
Boundary FirstKey(Evaluator& evaluator, const Domain& domain, PRED pred,
                  int64_t guess) {
  bool known = true;
  const auto holds = [&](int64_t key) {
    Value value;
    const auto outcome = evaluator.Evaluate(key, value);
    if (outcome == Outcome::VALUE) {
      return pred(value);
    }
    known = known && outcome == Outcome::OUT_OF_RANGE;
    const bool past_the_top = key > KEY_IN_RANGE;
    return past_the_top;
  };
  const bool upward = !holds(guess);
  const int64_t limit = upward ? domain.max_key : domain.min_key;
  int64_t lo = guess;
  int64_t hi = guess;
  for (uint64_t step = 1;; step *= 2) {
    const int64_t key = upward ? lo : hi;
    if (key == limit) {
      return {.known = known,
              .found = !upward,
              .none = upward,
              .key = domain.min_key};
    }
    const uint64_t room = upward ? uint64_t(limit) - uint64_t(key)
                                 : uint64_t(key) - uint64_t(limit);
    const int64_t next = room > step ? int64_t(upward ? uint64_t(key) + step
                                                      : uint64_t(key) - step)
                                     : limit;
    const bool next_holds = holds(next);
    (next_holds ? hi : lo) = next;
    if (next_holds == upward) {
      break;
    }
  }
  while (uint64_t(hi) - uint64_t(lo) > 1) {
    const auto middle = std::midpoint(lo, hi);
    (holds(middle) ? hi : lo) = middle;
  }
  return {.known = known, .found = true, .key = hi};
}

struct Bounds {
  Boundary lower;
  Boundary upper;
};

bool AddKeysAtTransitions(ClientContext& context, const Chain& chain,
                          const Domain& domain, int64_t from, int64_t to,
                          std::vector<int64_t>& keys) {
  const auto collect = [&](int64_t first, int64_t last,
                           std::vector<int64_t>& transitions) {
    return MonotonePredicateRule::zone_transitions &&
           MonotonePredicateRule::zone_transitions(
             context, chain.zones,
             std::saturating_sub(first, TRANSITION_MARGIN),
             std::saturating_add(last, TRANSITION_MARGIN), transitions);
  };
  const auto add = [&](int64_t key) {
    keys.push_back(key - 1);
    keys.push_back(key);
  };
  std::reference_wrapper<Expression> step(chain.root);
  for (idx_t depth = 1; depth <= chain.path.size(); depth++) {
    step = *BucketRewriteInput(step.get(), chain.path[depth - 1]);
    if (step.get().GetReturnType().id() != LogicalTypeId::TIMESTAMP_TZ) {
      continue;
    }
    std::vector<int64_t> transitions;
    if (depth == chain.path.size()) {
      if (!collect(from, to, transitions)) {
        return false;
      }
      absl::c_for_each(transitions, add);
      continue;
    }
    Chain inner(step.get());
    inner.path.assign(chain.path.begin() + depth, chain.path.end());
    Evaluator input(context, inner, domain);
    Value first;
    Value last;
    if (input.Evaluate(from, first) != Outcome::VALUE ||
        input.Evaluate(to, last) != Outcome::VALUE ||
        !collect(first.GetValueUnsafe<int64_t>(),
                 last.GetValueUnsafe<int64_t>(), transitions)) {
      return false;
    }
    for (const auto transition : transitions) {
      const auto passes = FirstKey(
        input, domain,
        [&](const Value& instant) {
          return instant.GetValueUnsafe<int64_t>() >= transition;
        },
        from);
      if (!passes.known) {
        return false;
      }
      if (passes.found && passes.key != domain.min_key) {
        add(passes.key);
      }
    }
  }
  return true;
}

bool ZoneMonotone(ClientContext& context, const Chain& chain,
                  Evaluator& evaluator, const Domain& domain,
                  const Bounds& bounds) {
  int64_t from = std::numeric_limits<int64_t>::max();
  int64_t to = std::numeric_limits<int64_t>::min();
  for (auto boundary : {bounds.lower, bounds.upper}) {
    if (!boundary.found) {
      continue;
    }
    from = std::min(from, boundary.key);
    to = std::max(to, boundary.key);
  }
  if (from > to) {
    return true;
  }
  std::vector<int64_t> keys;
  if (!AddKeysAtTransitions(context, chain, domain, from, to, keys)) {
    return false;
  }
  std::vector<Value> values;
  if (evaluator.Evaluate(keys, values) != Outcome::VALUE) {
    return false;
  }
  for (idx_t i = 0; i < values.size(); i += 2) {
    if (values[i] > values[i + 1]) {
      return false;
    }
  }
  return true;
}

std::unique_ptr<Expression> Compare(ExpressionType type,
                                    const Expression& input, Value value) {
  return BoundComparisonExpression::Create(
    type, input.Copy(),
    std::make_unique<BoundConstantExpression>(std::move(value)));
}

std::unique_ptr<Expression> Combine(ExpressionType type,
                                    std::unique_ptr<Expression> left,
                                    std::unique_ptr<Expression> right) {
  if (!left) {
    return right;
  }
  if (!right) {
    return left;
  }
  if (left->GetExpressionType() == type) {
    downCast<BoundConjunctionExpression>(*left).GetChildrenMutable().push_back(
      std::move(right));
    return left;
  }
  return std::make_unique<BoundConjunctionExpression>(type, std::move(left),
                                                      std::move(right));
}

std::unique_ptr<Expression> Conjoin(std::unique_ptr<Expression> left,
                                    std::unique_ptr<Expression> right) {
  return Combine(ExpressionType::CONJUNCTION_AND, std::move(left),
                 std::move(right));
}

std::unique_ptr<Expression> Disjoin(std::unique_ptr<Expression> left,
                                    std::unique_ptr<Expression> right) {
  return Combine(ExpressionType::CONJUNCTION_OR, std::move(left),
                 std::move(right));
}

struct RangeBuilder {
  const Domain& domain;
  const Expression& input;
  InfinityRule infinity;
  bool folds;

  std::unique_ptr<Expression> Key(ExpressionType type, int64_t key) const {
    return Compare(type, input, domain.ToValue(key));
  }
  std::unique_ptr<Expression> Infinite(ExpressionType type) const {
    return Compare(type, input, Value::Infinity(domain.type));
  }
  bool InhabitedInfinity() const {
    return infinity == InfinityRule::PRESERVED && domain.has_infinity;
  }
  bool ExcludedInfinity() const {
    return infinity == InfinityRule::NULLED && domain.has_infinity;
  }

  std::unique_ptr<Expression> Empty() const {
    return Conjoin(
      Key(ExpressionType::COMPARE_GREATERTHANOREQUALTO, domain.max_key),
      Key(ExpressionType::COMPARE_LESSTHAN, domain.max_key));
  }
  std::unique_ptr<Expression> FiniteLower() const {
    if (!ExcludedInfinity()) {
      return nullptr;
    }
    return domain.has_key_below_infinity
             ? Compare(ExpressionType::COMPARE_NOTEQUAL, input,
                       Value::NegativeInfinity(domain.type))
             : Key(ExpressionType::COMPARE_GREATERTHANOREQUALTO,
                   domain.min_key);
  }
  std::unique_ptr<Expression> FiniteUpper() const {
    return ExcludedInfinity()
             ? Key(ExpressionType::COMPARE_LESSTHANOREQUALTO, domain.max_key)
             : nullptr;
  }
  std::unique_ptr<Expression> Top() const {
    return InhabitedInfinity()
             ? Infinite(ExpressionType::COMPARE_GREATERTHANOREQUALTO)
             : nullptr;
  }
  std::unique_ptr<Expression> Ceiling() const {
    return InhabitedInfinity()
             ? Infinite(ExpressionType::COMPARE_LESSTHAN)
             : Key(ExpressionType::COMPARE_LESSTHANOREQUALTO, domain.max_key);
  }
  std::unique_ptr<Expression> Nothing() const {
    if (infinity == InfinityRule::NULLED || domain.has_infinity) {
      return Empty();
    }
    return Key(ExpressionType::COMPARE_GREATERTHAN, domain.max_key);
  }

  std::unique_ptr<Expression> AtLeast(const Boundary& boundary) const {
    if (boundary.none) {
      auto top = Top();
      return top ? std::move(top) : Nothing();
    }
    return Conjoin(
      Key(ExpressionType::COMPARE_GREATERTHANOREQUALTO, boundary.key),
      FiniteUpper());
  }

  std::unique_ptr<Expression> Below(const Boundary& boundary) const {
    if (boundary.none) {
      auto finite = FiniteLower();
      if (!InhabitedInfinity() && !finite) {
        return nullptr;
      }
      return Conjoin(Ceiling(), std::move(finite));
    }
    return Conjoin(Key(ExpressionType::COMPARE_LESSTHAN, boundary.key),
                   FiniteLower());
  }

  std::unique_ptr<Expression> Outside(const Boundary& lower,
                                      const Boundary& upper) const {
    if (lower.none && InhabitedInfinity() && !domain.floating) {
      return Infinite(ExpressionType::COMPARE_LESSTHANOREQUALTO);
    }
    if (upper.none) {
      return Disjoin(Below(lower), Top());
    }
    if (upper.key == lower.key + 1) {
      return Conjoin(Key(ExpressionType::COMPARE_NOTEQUAL, lower.key),
                     Conjoin(FiniteLower(), FiniteUpper()));
    }
    return Disjoin(Below(lower), AtLeast(upper));
  }

  std::unique_ptr<Expression> Between(const Boundary& lower,
                                      const Boundary& upper) const {
    if (lower.none) {
      return folds ? Empty() : nullptr;
    }
    if (!upper.none && upper.key == lower.key + 1) {
      return Key(ExpressionType::COMPARE_EQUAL, lower.key);
    }
    auto result = Key(ExpressionType::COMPARE_GREATERTHANOREQUALTO, lower.key);
    if (upper.none) {
      return Conjoin(std::move(result),
                     domain.has_infinity ? Ceiling() : nullptr);
    }
    return Conjoin(std::move(result),
                   Key(ExpressionType::COMPARE_LESSTHAN, upper.key));
  }

  std::unique_ptr<Expression> NullCheck(ExpressionType type) const {
    return ExpressionFilter::CreateNullCheckExpression(input.Copy(), type);
  }

  std::unique_ptr<Expression> NullSafe(ExpressionType type,
                                       const Boundary& lower,
                                       const Boundary& upper) const {
    const bool distinct = type == ExpressionType::COMPARE_DISTINCT_FROM;
    if (lower.none || (!upper.none && upper.key == lower.key)) {
      return std::make_unique<BoundConstantExpression>(
        Value::BOOLEAN(distinct));
    }
    if (!upper.none && upper.key == lower.key + 1) {
      return Key(type, lower.key);
    }
    return distinct ? Disjoin(Disjoin(AtLeast(upper), Below(lower)),
                              NullCheck(ExpressionType::OPERATOR_IS_NULL))
                    : Conjoin(Between(lower, upper),
                              NullCheck(ExpressionType::OPERATOR_IS_NOT_NULL));
  }
};

struct Search {
  Search(ClientContext& context_p, Chain chain_p, Domain domain_p)
    : context(context_p),
      chain(std::move(chain_p)),
      domain(std::move(domain_p)),
      evaluator(context_p, chain, domain) {}

  const LogicalType& ResultType() const { return evaluator.ResultType(); }
  RangeBuilder Builder() const {
    return RangeBuilder{domain, chain.input.get(), chain.infinity, chain.folds};
  }

  int64_t Guess(const Value& constant) const {
    try {
      auto guess = constant.DefaultTryCastAs(domain.type);
      if (!guess || guess->IsNull()) {
        return 0;
      }
      if (domain.floating && !std::isfinite(guess->GetValueUnsafe<double>())) {
        return 0;
      }
      if (domain.type.IsTemporal() &&
          (*guess == Value::Infinity(domain.type) ||
           *guess == Value::NegativeInfinity(domain.type))) {
        return 0;
      }
      const auto key = domain.Key(*guess);
      return key < domain.min_key || key > domain.max_key ? 0 : key;
    } catch (...) {
      return 0;
    }
  }

  Boundary Lower(const Value& constant, int64_t guess) {
    return First([&](const Value& v) { return v >= constant; }, guess);
  }

  Boundary Upper(const Value& constant, int64_t guess) {
    return First([&](const Value& v) { return v > constant; }, guess);
  }

  Boundary First(auto pred, int64_t guess) {
    auto boundary = FirstKey(evaluator, domain, pred, guess);
    boundary.known =
      boundary.known && (!domain.has_key_below_infinity || boundary.none ||
                         boundary.key != domain.min_key);
    return boundary;
  }

  bool Verified(const Bounds& bounds) {
    return bounds.lower.known && bounds.upper.known &&
           ZoneMonotone(context, chain, evaluator, domain, bounds);
  }

  ClientContext& context;
  Chain chain;
  Domain domain;
  Evaluator evaluator;
};

bool IsBucket(const BoundFunctionExpression& func,
              std::initializer_list<std::string_view> names) {
  return func.GetChildren().size() == 2 &&
         NameIn(func.Function().GetPrimaryName(), names);
}

bool OnlyCastsAndBuckets(const Chain& chain) {
  std::reference_wrapper<Expression> step(chain.root);
  for (const auto input : chain.path) {
    auto& func = downCast<BoundFunctionExpression>(step.get());
    if (!BoundCastExpression::IsCast(func) &&
        !IsBucket(func, {"date_trunc", "time_bucket"})) {
      return false;
    }
    step = *BucketRewriteInput(step.get(), input);
  }
  return true;
}

bool TruncatesColumn(const Chain& chain) {
  const auto& input = chain.input.get();
  return chain.path.size() == 1 &&
         input.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
         input.GetReturnType().id() != LogicalTypeId::TIMESTAMP_TZ &&
         IsBucket(downCast<BoundFunctionExpression>(chain.root.get()),
                  {"date_trunc"});
}

class Rewriter {
 public:
  Rewriter(ClientContext& context, bool filter_context)
    : context(context), filter_context(filter_context) {}

  std::unique_ptr<Expression> Rewrite(Expression& expr) {
    if (BoundComparisonExpression::IsComparison(expr)) {
      return Comparison(downCast<BoundFunctionExpression>(expr));
    }
    if (expr.GetExpressionType() == ExpressionType::COMPARE_BETWEEN &&
        expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
      return Between(downCast<BoundFunctionExpression>(expr));
    }
    if (expr.GetExpressionType() == ExpressionType::COMPARE_IN &&
        expr.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR) {
      return InList(downCast<BoundOperatorExpression>(expr));
    }
    return nullptr;
  }

 private:
  std::unique_ptr<Search> Prepare(Expression& expr) {
    Chain chain(expr);
    if (!Analyse(expr, chain) ||
        (chain.infinity == InfinityRule::NULLED && !filter_context)) {
      return nullptr;
    }
    auto& input = chain.input.get();
    if (input.IsVolatile() || !input.IsConsistent()) {
      return nullptr;
    }
    auto domain = Domain::For(chain.input.get().GetReturnType());
    if (!domain.valid) {
      return nullptr;
    }
    auto search =
      std::make_unique<Search>(context, std::move(chain), std::move(domain));
    Value value;
    return search->evaluator.Evaluate(KEY_IN_RANGE, value) == Outcome::VALUE
             ? std::move(search)
             : nullptr;
  }

  static bool IsInfinite(const Value& value) {
    const auto& type = value.type();
    if (type.IsTemporal()) {
      return value == Value::Infinity(type) ||
             value == Value::NegativeInfinity(type);
    }
    if (type.id() == LogicalTypeId::DOUBLE) {
      const auto d = value.GetValueUnsafe<double>();
      return std::isinf(d);
    }
    return false;
  }

  bool Constant(const Expression& expr, const LogicalType& type, Value& value,
                bool& infinite) {
    infinite = false;
    if (!TryFoldConstant(context, expr, value)) {
      return false;
    }
    if (value.IsNull() || value.type() != type) {
      return false;
    }
    if (type.id() == LogicalTypeId::DOUBLE &&
        std::isnan(value.GetValueUnsafe<double>())) {
      return false;
    }
    infinite = IsInfinite(value);
    return true;
  }

  bool Constant(const Expression& expr, const LogicalType& type, Value& value) {
    bool infinite = false;
    return Constant(expr, type, value, infinite) && !infinite;
  }

  std::unique_ptr<Expression> InfiniteConstant(const Search& search,
                                               ExpressionType type,
                                               const Value& constant) {
    const auto& domain = search.domain;
    if (search.chain.infinity != InfinityRule::PRESERVED ||
        !domain.has_infinity || domain.floating) {
      return nullptr;
    }
    const bool positive = constant == Value::Infinity(search.ResultType());
    if (!positive && domain.has_key_below_infinity) {
      return nullptr;
    }
    const auto& input = search.chain.input.get();
    const auto infinity = positive ? Value::Infinity(domain.type)
                                   : Value::NegativeInfinity(domain.type);
    switch (type) {
      case ExpressionType::COMPARE_EQUAL:
        return Compare(positive ? ExpressionType::COMPARE_GREATERTHANOREQUALTO
                                : ExpressionType::COMPARE_LESSTHANOREQUALTO,
                       input, infinity);
      case ExpressionType::COMPARE_NOTEQUAL:
        return Compare(positive ? ExpressionType::COMPARE_LESSTHAN
                                : ExpressionType::COMPARE_GREATERTHAN,
                       input, infinity);
      case ExpressionType::COMPARE_GREATERTHAN:
        return positive ? search.Builder().Empty()
                        : Compare(ExpressionType::COMPARE_GREATERTHAN, input,
                                  infinity);
      case ExpressionType::COMPARE_LESSTHAN:
        return positive
                 ? Compare(ExpressionType::COMPARE_LESSTHAN, input, infinity)
                 : search.Builder().Empty();
      default:
        return Compare(type, input, infinity);
    }
  }

  std::unique_ptr<Expression> Comparison(BoundFunctionExpression& comparison) {
    auto type = comparison.GetExpressionType();
    auto& left = BoundComparisonExpression::LeftMutable(comparison);
    auto& right = BoundComparisonExpression::RightMutable(comparison);
    std::reference_wrapper<Expression> function(*left);
    std::reference_wrapper<Expression> constant_expr(*right);
    if (left->IsFoldable() && !right->IsFoldable()) {
      function = *right;
      constant_expr = *left;
      type = FlipComparisonExpression(type);
    } else if (!right->IsFoldable()) {
      return nullptr;
    }
    auto search = Prepare(function.get());
    if (!search) {
      return nullptr;
    }
    Value constant;
    if (ComparisonAcceptsNulls(type)) {
      const bool distinct = type == ExpressionType::COMPARE_DISTINCT_FROM;
      if (!OnlyCastsAndBuckets(search->chain)) {
        return nullptr;
      }
      if (TryFoldConstant(context, constant_expr.get(), constant) &&
          constant.IsNull()) {
        return search->Builder().NullCheck(
          distinct ? ExpressionType::OPERATOR_IS_NOT_NULL
                   : ExpressionType::OPERATOR_IS_NULL);
      }
      if (filter_context && !distinct) {
        type = ExpressionType::COMPARE_EQUAL;
      } else if (!TruncatesColumn(search->chain)) {
        return nullptr;
      }
    }
    bool infinite = false;
    if (!Constant(constant_expr.get(), search->ResultType(), constant,
                  infinite)) {
      return nullptr;
    }
    if (infinite) {
      return InfiniteConstant(*search, type, constant);
    }
    Bounds bounds;
    const bool need_lower = type != ExpressionType::COMPARE_GREATERTHAN &&
                            type != ExpressionType::COMPARE_LESSTHANOREQUALTO;
    const bool need_upper =
      type != ExpressionType::COMPARE_GREATERTHANOREQUALTO &&
      type != ExpressionType::COMPARE_LESSTHAN;
    const auto guess = search->Guess(constant);
    if (need_lower) {
      bounds.lower = search->Lower(constant, guess);
    }
    if (need_upper) {
      bounds.upper = search->Upper(constant, guess);
    }
    if (!search->Verified(bounds)) {
      return nullptr;
    }
    auto builder = search->Builder();
    switch (type) {
      case ExpressionType::COMPARE_EQUAL:
        return builder.Between(bounds.lower, bounds.upper);
      case ExpressionType::COMPARE_NOTEQUAL:
        return builder.Outside(bounds.lower, bounds.upper);
      case ExpressionType::COMPARE_DISTINCT_FROM:
      case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
        return builder.NullSafe(type, bounds.lower, bounds.upper);
      case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
        return builder.AtLeast(bounds.lower);
      case ExpressionType::COMPARE_GREATERTHAN:
        return builder.AtLeast(bounds.upper);
      case ExpressionType::COMPARE_LESSTHAN:
        return builder.Below(bounds.lower);
      default:
        return builder.Below(bounds.upper);
    }
  }

  std::unique_ptr<Expression> Between(BoundFunctionExpression& between) {
    auto& function = *BoundBetweenExpression::InputMutable(between);
    auto search = Prepare(function);
    if (!search) {
      return nullptr;
    }
    Value low, high;
    const auto& result_type = search->ResultType();
    if (!Constant(BoundBetweenExpression::LowerBound(between), result_type,
                  low) ||
        !Constant(BoundBetweenExpression::UpperBound(between), result_type,
                  high)) {
      return nullptr;
    }
    const auto low_guess = search->Guess(low);
    const auto high_guess = search->Guess(high);
    const Bounds bounds{
      .lower = BoundBetweenExpression::LowerInclusive(between)
                 ? search->Lower(low, low_guess)
                 : search->Upper(low, low_guess),
      .upper = BoundBetweenExpression::UpperInclusive(between)
                 ? search->Upper(high, high_guess)
                 : search->Lower(high, high_guess),
    };
    if (!search->Verified(bounds)) {
      return nullptr;
    }
    return search->Builder().Between(bounds.lower, bounds.upper);
  }

  std::unique_ptr<Expression> InList(BoundOperatorExpression& in) {
    auto& children = in.GetChildrenMutable();
    if (children.size() < 2 || children.size() > 33) {
      return nullptr;
    }
    auto search = Prepare(*children[0]);
    if (!search) {
      return nullptr;
    }
    const auto& result_type = search->ResultType();
    std::vector<Value> constants;
    for (idx_t i = 1; i < children.size(); i++) {
      Value value;
      if (!Constant(*children[i], result_type, value)) {
        if (filter_context && TryFoldConstant(context, *children[i], value) &&
            value.IsNull()) {
          continue;
        }
        return nullptr;
      }
      constants.push_back(std::move(value));
    }
    if (constants.empty()) {
      return nullptr;
    }
    auto result = std::make_unique<BoundConjunctionExpression>(
      ExpressionType::CONJUNCTION_OR);
    for (auto& constant : constants) {
      const auto guess = search->Guess(constant);
      const Bounds bounds{.lower = search->Lower(constant, guess),
                          .upper = search->Upper(constant, guess)};
      if (!search->Verified(bounds)) {
        return nullptr;
      }
      auto range = search->Builder().Between(bounds.lower, bounds.upper);
      if (!range) {
        return nullptr;
      }
      result->GetChildrenMutable().push_back(std::move(range));
    }
    if (result->GetChildren().size() == 1) {
      return std::move(result->GetChildrenMutable()[0]);
    }
    return std::move(result);
  }

  ClientContext& context;
  bool filter_context;
};

void CollectLeafSlots(
  BoundConjunctionExpression& conjunction,
  std::vector<std::reference_wrapper<std::unique_ptr<Expression>>>& slots) {
  for (auto& child : conjunction.GetChildrenMutable()) {
    if (child->GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
      CollectLeafSlots(downCast<BoundConjunctionExpression>(*child), slots);
    } else {
      slots.emplace_back(child);
    }
  }
}

std::unique_ptr<Expression> RewriteConjunction(
  Rewriter& rewriter, BoundConjunctionExpression& conjunction) {
  std::vector<std::reference_wrapper<std::unique_ptr<Expression>>> leaves;
  CollectLeafSlots(conjunction, leaves);
  std::vector<std::unique_ptr<Expression>> replacements;
  bool changed = false;
  for (auto& leaf : leaves) {
    replacements.push_back(rewriter.Rewrite(*leaf.get()));
    changed = changed || replacements.back();
  }
  if (!changed) {
    return nullptr;
  }
  auto copy = conjunction.Copy();
  std::vector<std::reference_wrapper<std::unique_ptr<Expression>>> slots;
  CollectLeafSlots(downCast<BoundConjunctionExpression>(*copy), slots);
  for (idx_t i = 0; i < slots.size(); i++) {
    if (replacements[i]) {
      slots[i].get() = std::move(replacements[i]);
    }
  }
  return copy;
}

}  // namespace

std::unique_ptr<Expression> MonotonePredicateRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  ExpressionBindings& bindings, bool& changes_made, bool is_root) const {
  auto& expr = bindings[0].get();
  const bool filter_context =
    is_root && op.type == LogicalOperatorType::LOGICAL_FILTER;
  Rewriter predicates(rewriter.context, filter_context);
  if (filter_context &&
      expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
    return RewriteConjunction(predicates,
                              downCast<BoundConjunctionExpression>(expr));
  }
  return predicates.Rewrite(expr);
}

}  // namespace duckdb
