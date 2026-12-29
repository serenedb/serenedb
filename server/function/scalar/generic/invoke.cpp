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

#include <absl/cleanup/cleanup.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "server/function/lambda_functions.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/function/scalar_function.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/lambda.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {
namespace {

static void PropagateLambdaProperties(BoundScalarFunction& function,
                                      const Expression& lambda_expr) {
  if (lambda_expr.IsVolatile()) {
    function.SetVolatile();
  }
  if (lambda_expr.CanThrow()) {
    function.SetFallible();
  }
}

struct LambdaInvokeData final : public LambdaFunctionData {
  std::shared_ptr<Expression> lambda_expr;

  explicit LambdaInvokeData(std::shared_ptr<Expression> lambda_expr_p)
    : lambda_expr(std::move(lambda_expr_p)) {}

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<LambdaInvokeData>(lambda_expr);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<LambdaInvokeData>(other_p);
    return LambdaExpressionEquals(lambda_expr, other.lambda_expr);
  }

  //! Writes nothing: the lambda is serialized as the first child
  static void Serialize(Serializer&, const optional_ptr<FunctionData>,
                        const BoundScalarFunction&) {}

  //! Deserializes a lambda function's bind data
  static std::unique_ptr<FunctionData> Deserialize(
    Deserializer& deserializer, BoundScalarFunction& function) {
    const auto& arguments =
      deserializer.Get<const std::vector<std::unique_ptr<Expression>>&>();
    SDB_ENSURE(!arguments.empty() && arguments[0]->GetExpressionClass() ==
                                       ExpressionClass::BOUND_LAMBDA,
               "invoke was written without its lambda");
    const auto& lambda = downCast<BoundLambdaExpression>(*arguments[0]);
    PropagateLambdaProperties(function, *lambda.LambdaExpr());
    return std::make_unique<LambdaInvokeData>(lambda.SharedLambdaExpr());
  }

  optional_ptr<const Expression> GetLambdaExpression() const override {
    return lambda_expr.get();
  }

  void SetLambdaExpression(std::shared_ptr<Expression> lambda_expr_p) override {
    lambda_expr = std::move(lambda_expr_p);
  }
};

void MarkUnconditionalReads(const Expression& expr, std::vector<bool>& read) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_REF: {
      const auto index = downCast<BoundReferenceExpression>(expr).Index();
      D_ASSERT(index < read.size());
      read[index] = true;
      return;
    }
    case ExpressionClass::BOUND_CASE: {
      auto& checks = downCast<BoundCaseExpression>(expr).CaseChecks();
      if (!checks.empty()) {
        MarkUnconditionalReads(*checks[0].when_expr, read);
      }
      return;
    }
    case ExpressionClass::BOUND_CONJUNCTION: {
      auto& children = downCast<BoundConjunctionExpression>(expr).GetChildren();
      if (!children.empty()) {
        MarkUnconditionalReads(*children[0], read);
      }
      return;
    }
    case ExpressionClass::BOUND_OPERATOR: {
      auto& children = downCast<BoundOperatorExpression>(expr).GetChildren();
      if (expr.GetExpressionType() != ExpressionType::OPERATOR_TRY &&
          !children.empty()) {
        MarkUnconditionalReads(*children[0], read);
      }
      return;
    }
    case ExpressionClass::BOUND_FUNCTION: {
      auto& function = downCast<BoundFunctionExpression>(expr);
      if (function.Function().GetLazyArguments()) {
        return;
      }
      auto& children = function.GetChildren();
      const auto eager = function.Function().HasBindLambdaCallback()
                           ? std::min<idx_t>(1, children.size())
                           : children.size();
      for (idx_t i = 0; i < eager; i++) {
        MarkUnconditionalReads(*children[i], read);
      }
      return;
    }
    default:
      return;
  }
}

class InvokeArguments final : public LazyColumns {
 public:
  InvokeArguments(ExpressionState& state_p, const BoundFunctionExpression& expr,
                  idx_t parameter_count)
    : state(state_p) {
    const auto column_count = expr.GetChildren().size() - 1;
    std::vector<bool> read(column_count, false);
    MarkUnconditionalReads(
      *downCast<BoundLambdaExpression>(*expr.GetChildren()[0]).LambdaExpr(),
      read);
    arguments.reserve(column_count);
    std::vector<LogicalType> types;
    types.reserve(column_count);
    for (idx_t column = 0; column < column_count; column++) {
      auto& argument = arguments.emplace_back();
      argument.child =
        column < parameter_count ? parameter_count - column : column + 1;
      auto& child = *expr.GetChildren()[argument.child];
      argument.strict = read[column] || child.IsVolatile();
      types.push_back(child.GetReturnType());
    }
    stores.Initialize(state.GetAllocator(), types);
    placeholders.InitializeEmpty(types);
  }

  void Reset(DataChunk& chunk, idx_t count) {
    rows = count;
    for (idx_t column = 0; column < arguments.size(); column++) {
      chunk.data[column].Reference(placeholders.data[column]);
    }
    for (idx_t column = 0; column < arguments.size(); column++) {
      auto& argument = arguments[column];
      argument.stored = 0;
      argument.complete = false;
      argument.partial = false;
      argument.owned = false;
      if (argument.strict) {
        Fill(chunk, column, nullptr, count, nullptr);
      }
    }
  }

  bool Load(DataChunk& chunk, idx_t column, const SelectionVector* sel,
            idx_t count, Vector& result) override {
    return Fill(chunk, column, sel, count, &result);
  }

 private:
  bool Fill(DataChunk& chunk, idx_t column, const SelectionVector* sel,
            idx_t count, optional_ptr<Vector> result) {
    auto& argument = arguments[column];
    if (argument.complete) {
      return false;
    }
    auto& executor = *state.root.executor;
    if (count == rows && !argument.partial) {
      auto& values = state.intermediate_chunk.data[argument.child];
      executor.ExecuteArgument(state, argument.child, nullptr, rows, values);
      chunk.data[column].Reference(values);
      argument.complete = true;
      return false;
    }
    auto& values = stores.data[column];
    if (!argument.partial) {
      stores.ResetColumn(column);
      argument.partial = true;
      argument.loaded.assign(rows, false);
      argument.positions.Initialize(rows);
      for (idx_t row = 0; row < rows; row++) {
        argument.positions.set_index(row, 0);
      }
    }
    SelectionVector missing(count);
    idx_t missing_count = 0;
    for (idx_t i = 0; i < count; i++) {
      const auto row = sel ? sel->get_index(i) : i;
      if (!argument.loaded[row]) {
        argument.loaded[row] = true;
        missing.set_index(missing_count++, row);
      }
    }
    if (missing_count == 0) {
      return false;
    }
    bool computed = false;
    absl::Cleanup unmark = [&] {
      if (!computed) {
        for (idx_t i = 0; i < missing_count; i++) {
          argument.loaded[missing.get_index(i)] = false;
        }
      }
    };
    const bool requested = missing_count == count;
    if (argument.stored == 0) {
      executor.ExecuteArgument(state, argument.child, &missing, missing_count,
                               values);
      if (requested) {
        result->Reference(values);
      }
    } else {
      if (!argument.owned) {
        Vector owned(values.GetType(), rows);
        VectorOperations::Copy(values, owned, argument.stored, 0, 0);
        values.Reference(owned);
        argument.owned = true;
      }
      Vector loaded(values.GetType(), missing_count);
      executor.ExecuteArgument(state, argument.child, &missing, missing_count,
                               loaded);
      VectorOperations::Copy(loaded, values, missing_count, 0, argument.stored);
      FlatVector::SetSize(values, argument.stored + missing_count);
      if (requested) {
        result->Reference(loaded);
      }
    }
    for (idx_t i = 0; i < missing_count; i++) {
      argument.positions.set_index(missing.get_index(i), argument.stored + i);
    }
    argument.stored += missing_count;
    chunk.data[column].Slice(values, argument.positions, rows);
    argument.complete = argument.stored == rows;
    computed = true;
    return requested;
  }

  struct Argument {
    idx_t child = 0;
    bool strict = false;
    bool complete = false;
    bool partial = false;
    bool owned = false;
    idx_t stored = 0;
    std::vector<bool> loaded;
    SelectionVector positions;
  };

  ExpressionState& state;
  std::vector<Argument> arguments;
  DataChunk stores;
  DataChunk placeholders;
  idx_t rows = 0;
};

struct LambdaInvokeState final : public FunctionLocalState {
  std::unique_ptr<ExpressionExecutor> executor;
  DataChunk input_chunk;
  InvokeArguments arguments;

  LambdaInvokeState(std::unique_ptr<ExpressionExecutor> executor_p,
                    std::span<const LogicalType> input_types,
                    const idx_t parameter_count, ExpressionState& state,
                    const BoundFunctionExpression& expr)
    : executor(std::move(executor_p)), arguments(state, expr, parameter_count) {
    input_chunk.InitializeEmpty(input_types);
    executor->lazy_columns = &arguments;
  }

  static std::unique_ptr<FunctionLocalState> Init(
    ExpressionState& state, const BoundFunctionExpression& expr,
    FunctionData*) {
    auto& bound_lambda_expr =
      downCast<BoundLambdaExpression>(*expr.GetChildren()[0]);
    const auto parameter_count = bound_lambda_expr.ParameterCount();
    D_ASSERT(parameter_count < expr.GetChildren().size());

    // children[0] is the lambda placeholder itself, the parameters follow it.
    // The lambda body refers to its parameters in reverse order, so the input
    // chunk lists them reversed
    std::vector<LogicalType> input_types;
    input_types.reserve(expr.GetChildren().size() - 1);
    for (idx_t i = 0; i < parameter_count; i++) {
      input_types.push_back(
        expr.GetChildren()[parameter_count - i]->GetReturnType());
    }
    for (idx_t i = parameter_count + 1; i < expr.GetChildren().size(); i++) {
      input_types.push_back(expr.GetChildren()[i]->GetReturnType());
    }

    auto executor = std::make_unique<ExpressionExecutor>(
      state, *bound_lambda_expr.LambdaExpr());
    return std::make_unique<LambdaInvokeState>(std::move(executor), input_types,
                                               parameter_count, state, expr);
  }
};

void LambdaInvokeFunction(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  auto& lstate =
    downCast<LambdaInvokeState>(*ExecuteFunctionState::GetFunctionState(state));
  const auto count = args.size();
  lstate.arguments.Reset(lstate.input_chunk, count);
  lstate.input_chunk.SetChildCardinality(count);
  lstate.executor->ExecuteExpression(lstate.input_chunk, result);
}

std::unique_ptr<FunctionData> LambdaInvokeBind(BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  // the list column and the bound lambda expression
  if (arguments[0]->GetExpressionClass() != ExpressionClass::BOUND_LAMBDA) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG("Invalid lambda expression passed to 'invoke' function."));
  }

  auto& bound_lambda_expr = downCast<BoundLambdaExpression>(*arguments[0]);
  if (bound_lambda_expr.ParameterCount() != arguments.size() - 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
      ERR_MSG("The number of lambda parameters does not match the number of "
              "arguments passed to the 'invoke' function, expected ",
              bound_lambda_expr.ParameterCount(), ", got ",
              arguments.size() - 1, "."));
  }

  bound_function.SetReturnType(bound_lambda_expr.LambdaExpr()->GetReturnType());
  PropagateLambdaProperties(bound_function, *bound_lambda_expr.LambdaExpr());

  return std::make_unique<LambdaInvokeData>(
    bound_lambda_expr.SharedLambdaExpr());
}

LogicalType LambdaInvokeBindParameters(
  ClientContext& context, std::span<const LogicalType> function_child_types,
  const idx_t parameter_idx,
  optional_ptr<BindLambdaContext> bind_lambda_context) {
  // The first parameter is always the lambda
  auto child_idx = parameter_idx + 1;
  if (child_idx >= function_child_types.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
      ERR_MSG("The number of lambda parameters does not match the number of "
              "arguments passed to the 'invoke' function, expected at least ",
              parameter_idx + 1, ", got ", function_child_types.size() - 1,
              "."));
  }
  return function_child_types[child_idx];
}

}  // namespace

ScalarFunction InvokeFun::GetFunction() {
  ScalarFunction fun("invoke", {}, LogicalType::ANY, LambdaInvokeFunction);
  fun.GetSignature()
    .AddParameter("lambda", LogicalType::LAMBDA)
    .AddParameter("arg1", LogicalType::ANY);
  fun.SetBindCallback(LambdaInvokeBind);
  fun.GetSignature().AddArgs("args", LogicalType::ANY);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.SetBindLambdaCallback(LambdaInvokeBindParameters);
  fun.SetInitStateCallback(LambdaInvokeState::Init);
  fun.SetSerializeCallback(LambdaInvokeData::Serialize);
  fun.SetDeserializeCallback(LambdaInvokeData::Deserialize);
  // the lambda expression that is executed for every row can throw
  fun.SetFallible();
  fun.SetLazyArguments(true);
  return fun;
}

}  // namespace duckdb
