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

#include "server/parser/expression/between.hpp"

#include <type_traits>

#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/vector/executor/ternary.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/comparison/functions.hpp"
#include "server/function/scalar_function.hpp"
#include "server/planner/expression/between.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

struct BetweenFunctionData : public FunctionData {
  BetweenFunctionData(bool lower_inclusive, bool upper_inclusive)
    : lower_inclusive(lower_inclusive), upper_inclusive(upper_inclusive) {}

  bool lower_inclusive;
  bool upper_inclusive;

 public:
  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<BetweenFunctionData>(lower_inclusive,
                                                 upper_inclusive);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<BetweenFunctionData>(other_p);
    return lower_inclusive == other.lower_inclusive &&
           upper_inclusive == other.upper_inclusive;
  }
};

template<bool LOWER_INCLUSIVE, bool UPPER_INCLUSIVE>
struct BetweenOperator {
  using Lower =
    std::conditional_t<LOWER_INCLUSIVE, GreaterThanEquals, GreaterThan>;
  using Upper = std::conditional_t<UPPER_INCLUSIVE, LessThanEquals, LessThan>;

  template<typename T>
  static inline bool Operation(T input, T lower, T upper) {
    return Lower::template Operation<T>(input, lower) &&
           Upper::template Operation<T>(input, upper);
  }
};

template<typename FUNC, typename OTHERWISE>
static auto ResolveBetween(const BoundFunctionExpression& between,
                           const Vector& input, FUNC&& func,
                           OTHERWISE&& otherwise) {
  return irs::ResolveFlags(
    {BoundBetweenExpression::LowerInclusive(between),
     BoundBetweenExpression::UpperInclusive(between)},
    [&]<bool LOWER_INCLUSIVE, bool UPPER_INCLUSIVE> IRS_FORCE_INLINE {
      using OP = BetweenOperator<LOWER_INCLUSIVE, UPPER_INCLUSIVE>;
      return irs::ResolveOr<PrimitiveTypes::BoolAsByte>(
        input.GetType().InternalType(),
        [&]<typename T> IRS_FORCE_INLINE {
          return func.template operator()<T, OP>();
        },
        otherwise);
    });
}

static bool TryBetweenExecute(const BoundFunctionExpression& between,
                              const Vector& input, const Vector& lower,
                              const Vector& upper, Vector& result) {
  if (!input.Validity().CannotHaveNull() ||
      !lower.Validity().CannotHaveNull() ||
      !upper.Validity().CannotHaveNull()) {
    return false;
  }
  return ResolveBetween(
    between, input,
    [&]<typename T, typename OP> IRS_FORCE_INLINE {
      TernaryExecutor::Execute<T, T, T, bool>(
        input, lower, upper, result, [](T value, T lower_bound, T upper_bound) {
          return OP::template Operation<T>(value, lower_bound, upper_bound);
        });
      return true;
    },
    [] { return false; });
}

static void CompareLower(const BoundFunctionExpression& between,
                         const Vector& input, const Vector& lower,
                         Vector& result) {
  if (BoundBetweenExpression::LowerInclusive(between)) {
    VectorOperations::GreaterThanEquals(input, lower, result);
  } else {
    VectorOperations::GreaterThan(input, lower, result);
  }
}

static void CompareUpper(const BoundFunctionExpression& between,
                         const Vector& input, const Vector& upper,
                         Vector& result) {
  if (BoundBetweenExpression::UpperInclusive(between)) {
    VectorOperations::LessThanEquals(input, upper, result);
  } else {
    VectorOperations::LessThan(input, upper, result);
  }
}

void BetweenFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& between_expr = downCast<BoundFunctionExpression>(state.expr);

  const auto& input = args.data[0];
  const auto& lower = args.data[1];
  const auto& upper = args.data[2];
  if (TryBetweenExecute(between_expr, input, lower, upper, result)) {
    return;
  }

  Vector intermediate1(LogicalType::BOOLEAN);
  Vector intermediate2(LogicalType::BOOLEAN);
  CompareLower(between_expr, input, lower, intermediate1);
  CompareUpper(between_expr, input, upper, intermediate2);
  VectorOperations::And(intermediate1, intermediate2, result);
}

struct GuardedBetweenState final : public FunctionLocalState {
  explicit GuardedBetweenState(const Expression& between) : open(between) {}

  static std::unique_ptr<FunctionLocalState> Init(
    ExpressionState& state, const BoundFunctionExpression& expr,
    FunctionData* bind_data) {
    return std::make_unique<GuardedBetweenState>(expr);
  }

  UndecidedRows open;
};

void GuardedBetweenFunction(DataChunk& args, ExpressionState& state,
                            Vector& result) {
  auto& between = downCast<BoundFunctionExpression>(state.expr);
  auto& open = downCast<GuardedBetweenState>(
                 *ExecuteFunctionState::GetFunctionState(state))
                 .open;
  auto& executor = *state.root.executor;
  const auto count = args.size();
  auto& input = args.data[0];
  auto& lower = args.data[1];
  executor.ExecuteArgument(state, 0, nullptr, count, input);
  executor.ExecuteArgument(state, 1, nullptr, count, lower);
  Vector above(LogicalType::BOOLEAN);
  CompareLower(between, input, lower, above);
  if (!executor.ExecuteUndecided(
        state, 2, open, above, downCast<ExecuteFunctionState>(state).input_sel,
        count)) {
    result.Reference(above);
    return;
  }
  Vector below(LogicalType::BOOLEAN);
  CompareUpper(between, input, args.data[2], below);
  VectorOperations::And(above, below, result);
}

idx_t BetweenSelect(DataChunk& args, ExpressionState& state,
                    optional_ptr<const SelectionVector> sel,
                    optional_ptr<SelectionVector> true_sel,
                    optional_ptr<SelectionVector> false_sel) {
  const auto& input = args.data[0];
  const auto& lower = args.data[1];
  const auto& upper = args.data[2];
  auto count = args.size();

  return ResolveBetween(
    downCast<BoundFunctionExpression>(state.expr), input,
    [&]<typename T, typename OP> IRS_FORCE_INLINE {
      return TernaryExecutor::Select<T, T, T, OP>(input, lower, upper, sel,
                                                  count, true_sel, false_sel);
    },
    [&] {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Invalid Type [", input.GetType().ToString(),
                              "]: Invalid type for BETWEEN"));
    });
}

std::unique_ptr<Expression> BoundBetweenExpression::Create(
  std::unique_ptr<Expression> input, std::unique_ptr<Expression> lower,
  std::unique_ptr<Expression> upper, bool lower_inclusive,
  bool upper_inclusive) {
  auto function = BetweenFun::GetFunction();
  if (upper->IsObservable()) {
    function.SetLazyArguments(true);
    function.SetFunctionCallback(GuardedBetweenFunction);
    function.SetSelectCallback(nullptr);
    function.SetInitStateCallback(GuardedBetweenState::Init);
  } else if (input->GetReturnType().IsNested()) {
    function.SetSelectCallback(nullptr);
  }

  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(std::move(input));
  children.push_back(std::move(lower));
  children.push_back(std::move(upper));

  auto function_data =
    std::make_unique<BetweenFunctionData>(lower_inclusive, upper_inclusive);

  auto result = std::make_unique<BoundFunctionExpression>(
    BoundScalarFunction(
      std::make_shared<const ScalarFunction>(std::move(function))),
    std::move(children), std::move(function_data), false);
  return std::move(result);
}

std::unique_ptr<FunctionData> BindBetweenFun(BindScalarFunctionInput& input) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Between function cannot be called directly"));
}

std::string BetweenToString(FunctionToStringInput& input) {
  const auto& range = downCast<BetweenFunctionData>(*input.bind_data);
  if (range.lower_inclusive && range.upper_inclusive) {
    return BetweenExpression::ToString(*input.children[0], *input.children[1],
                                       *input.children[2]);
  }
  const auto value = input.children[0]->ToString();
  return absl::StrCat("(", value, range.lower_inclusive ? " >= " : " > ",
                      input.children[1]->ToString(), " AND ", value,
                      range.upper_inclusive ? " <= " : " < ",
                      input.children[2]->ToString(), ")");
}

ExpressionType BetweenGetExpressionType(FunctionToStringInput& input) {
  return ExpressionType::COMPARE_BETWEEN;
}

void BetweenFunctionSerialize(Serializer& serializer,
                              const optional_ptr<FunctionData> bind_data_p,
                              const BoundScalarFunction& function) {
  auto& bind_data = downCast<BetweenFunctionData>(*bind_data_p);
  serializer.WriteProperty(100, "lower_inclusive", bind_data.lower_inclusive);
  serializer.WriteProperty(101, "upper_inclusive", bind_data.upper_inclusive);
}

std::unique_ptr<FunctionData> BetweenFunctionDeserialize(
  Deserializer& deserializer, BoundScalarFunction& function) {
  auto lower_inclusive =
    deserializer.ReadProperty<bool>(100, "lower_inclusive");
  auto upper_inclusive =
    deserializer.ReadProperty<bool>(101, "upper_inclusive");
  return std::make_unique<BetweenFunctionData>(lower_inclusive,
                                               upper_inclusive);
}

ScalarFunction BetweenFun::GetFunction() {
  ScalarFunction between_fun("__between", {}, LogicalType::BOOLEAN,
                             BetweenFunction, BindBetweenFun);
  between_fun.GetSignature()
    .AddParameter("input", LogicalType::ANY)
    .AddParameter("lower", LogicalType::ANY)
    .AddParameter("upper", LogicalType::ANY);
  between_fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  between_fun.SetToStringCallback(BetweenToString);
  between_fun.SetGetExpressionTypeCallback(BetweenGetExpressionType);
  between_fun.SetSerializeCallback(BetweenFunctionSerialize);
  between_fun.SetDeserializeCallback(BetweenFunctionDeserialize);
  between_fun.SetSelectCallback(BetweenSelect);
  return between_fun;
}

//===--------------------------------------------------------------------===//
// BoundBetweenExpression
//===--------------------------------------------------------------------===//
bool BoundBetweenExpression::LowerInclusive(
  const BoundFunctionExpression& between_expr) {
  auto& data = downCast<BetweenFunctionData>(*between_expr.BindInfo());
  return data.lower_inclusive;
}

bool BoundBetweenExpression::UpperInclusive(
  const BoundFunctionExpression& between_expr) {
  auto& data = downCast<BetweenFunctionData>(*between_expr.BindInfo());
  return data.upper_inclusive;
}

bool BoundBetweenExpression::HasValidBindData(
  const BoundFunctionExpression& between_expr) {
  return between_expr.BindInfo() != nullptr;
}

const Expression& BoundBetweenExpression::Input(
  const BoundFunctionExpression& between_expr) {
  return *between_expr.GetChildren()[0];
}

const Expression& BoundBetweenExpression::LowerBound(
  const BoundFunctionExpression& between_expr) {
  return *between_expr.GetChildren()[1];
}

const Expression& BoundBetweenExpression::UpperBound(
  const BoundFunctionExpression& between_expr) {
  return *between_expr.GetChildren()[2];
}

std::unique_ptr<Expression>& BoundBetweenExpression::InputMutable(
  BoundFunctionExpression& between_expr) {
  return between_expr.GetChildrenMutable()[0];
}

std::unique_ptr<Expression>& BoundBetweenExpression::LowerBoundMutable(
  BoundFunctionExpression& between_expr) {
  return between_expr.GetChildrenMutable()[1];
}

std::unique_ptr<Expression>& BoundBetweenExpression::UpperBoundMutable(
  BoundFunctionExpression& between_expr) {
  return between_expr.GetChildrenMutable()[2];
}

}  // namespace duckdb
