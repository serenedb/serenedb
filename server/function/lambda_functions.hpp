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

#pragma once

#include <span>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/list.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/function.hpp"
#include "server/function/scalar_function.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

class LambdaCaptures final : public LazyColumns {
 public:
  LambdaCaptures(ExpressionState& state, const BoundFunctionExpression& expr,
                 idx_t first_column, idx_t first_child);

  void Reset(idx_t rows);
  void SetRows(const SelectionVector& rows, idx_t count, bool consecutive,
               idx_t first_row);
  bool Load(DataChunk& chunk, idx_t column, const SelectionVector* sel,
            idx_t count, Vector& result) override;
  bool AllConstant(const Vector& list) const {
    return all_constant && list.GetVectorType() == VectorType::CONSTANT_VECTOR;
  }

 private:
  struct Capture {
    std::vector<bool> loaded;
    SelectionVector positions;
    SelectionVector slice;
    idx_t stored = 0;
    bool constant = false;
    bool owned = false;
    bool sliced = false;
  };

  void LoadRows(idx_t capture, const SelectionVector& missing, idx_t count);

  ExpressionState& state;
  idx_t first_column;
  idx_t first_child;
  std::vector<Capture> captures;
  DataChunk stores;
  DataChunk views;
  optional_ptr<const SelectionVector> rows;
  idx_t row_count = 0;
  bool consecutive_rows = false;
  bool all_constant = true;
  idx_t first_row = 0;
  idx_t chunk_rows = 0;
};

struct LambdaFunctionData : public FunctionData {
  static bool LambdaExpressionEquals(const std::shared_ptr<Expression>& left,
                                     const std::shared_ptr<Expression>& right) {
    return left == right || (left && right && left->Equals(*right));
  }

  virtual optional_ptr<const Expression> GetLambdaExpression() const = 0;
  virtual void SetLambdaExpression(std::shared_ptr<Expression> lambda_expr) = 0;
};

struct ListLambdaBindData final : public LambdaFunctionData {
 public:
  ListLambdaBindData(const LogicalType& return_type,
                     std::shared_ptr<Expression> lambda_expr,
                     const bool has_index = false,
                     const bool has_initial = false)
    : return_type(return_type),
      lambda_expr(std::move(lambda_expr)),
      has_index(has_index),
      has_initial(has_initial),
      is_volatile(this->lambda_expr && this->lambda_expr->IsVolatile()) {}

  //! Return type of the scalar function
  LogicalType return_type;
  //! Lambda expression that the expression executor executes
  std::shared_ptr<Expression> lambda_expr;
  //! True, if the last parameter in a lambda parameter list represents the
  //! index of the current list element
  bool has_index;
  bool has_initial;
  bool is_volatile;

 public:
  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<ListLambdaBindData>(*this);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<ListLambdaBindData>(other_p);
    return LambdaExpressionEquals(lambda_expr, other.lambda_expr) &&
           return_type == other.return_type && has_index == other.has_index &&
           has_initial == other.has_initial;
  }

  //! Serializes a lambda function's bind data
  static void Serialize(Serializer& serializer,
                        const optional_ptr<FunctionData> bind_data_p,
                        const BoundScalarFunction& function);
  //! Deserializes a lambda function's bind data
  static std::unique_ptr<FunctionData> Deserialize(Deserializer& deserializer,
                                                   BoundScalarFunction&);

  optional_ptr<const Expression> GetLambdaExpression() const override {
    return lambda_expr.get();
  }

  void SetLambdaExpression(std::shared_ptr<Expression> lambda_expr_p) override {
    lambda_expr = std::move(lambda_expr_p);
    is_volatile = lambda_expr->IsVolatile();
  }
};

class LambdaFunctions {
 public:
  //! Returns the list child type
  static LogicalType DetermineListChildType(const LogicalType& child_type);
  static LogicalType ReduceAccumulatorType(
    ClientContext& context, const LogicalType& first_type, bool has_initial,
    const LogicalType& lambda_return_type);

  //! A function of a list and a lambda over its elements, and by default over
  //! their positions too
  static ScalarFunction ForElements(LogicalType return_type,
                                    scalar_function_t execute,
                                    bind_scalar_function_t bind);

  static void RequireLambda(const Expression& argument);

  //! Checks for NULL list parameter and prepared statements and adds bound cast
  //! expression
  static std::unique_ptr<FunctionData> ListLambdaPrepareBind(
    std::span<std::unique_ptr<Expression>> arguments, ClientContext& context,
    BoundScalarFunction& bound_function);

  //! Returns the ListLambdaBindData containing the lambda expression
  static std::unique_ptr<FunctionData> ListLambdaBind(
    ClientContext&, BoundScalarFunction& bound_function,
    std::span<std::unique_ptr<Expression>> arguments,
    const bool has_index = false);

  //! Internally executes list_transform
  static void ListTransformFunction(DataChunk& args, ExpressionState& state,
                                    Vector& result);
  //! Internally executes list_filter
  static void ListFilterFunction(DataChunk& args, ExpressionState& state,
                                 Vector& result);
  static void ListAnyFunction(DataChunk& args, ExpressionState& state,
                              Vector& result);
  static void ListAllFunction(DataChunk& args, ExpressionState& state,
                              Vector& result);
  //! Internally executes list_reduce
  static void ListReduceFunction(DataChunk& args, ExpressionState& state,
                                 Vector& result);
  static void ExecuteArguments(DataChunk& args, ExpressionState& state,
                               idx_t eager_count);

 public:
  //! LambdaInfo sets up and stores the information needed by all lambda
  //! functions
  struct LambdaInfo {
    explicit LambdaInfo(DataChunk& args, ExpressionState& state, Vector& result,
                        bool& result_is_null)
      : result(result),
        row_count(args.size()),
        is_all_constant(args.AllConstant()) {
      Vector& list_column = args.data[0];

      result.SetVectorType(VectorType::FLAT_VECTOR);
      result_validity = &FlatVector::ValidityMutable(result);

      if (list_column.GetType().id() == LogicalTypeId::SQLNULL) {
        ConstantVector::SetNull(result, count_t(row_count));
        result_is_null = true;
        return;
      }

      // get the lambda expression
      auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
      auto& bind_info = downCast<ListLambdaBindData>(*func_expr.BindInfo());
      lambda_expr = bind_info.lambda_expr.get();
      is_volatile = bind_info.is_volatile;
      has_index = bind_info.has_index;
      has_initial = bind_info.has_initial;

      // get the list column entries
      list_column.ToUnifiedFormat(list_column_format);
      list_entries =
        UnifiedVectorFormat::GetData<list_entry_t>(list_column_format);
      child_vector = &ListVector::GetChildMutable(list_column);

      // get the lambda column data for all other input vectors
      D_ASSERT(args.data[1].GetType().id() == LogicalTypeId::LAMBDA);
      columns = std::span<Vector>(args.data).subspan(2);
    }

    const list_entry_t* list_entries;
    UnifiedVectorFormat list_column_format;
    optional_ptr<Vector> child_vector;
    Vector& result;
    optional_ptr<ValidityMask> result_validity;
    std::span<Vector> columns;
    optional_ptr<const Expression> lambda_expr;

    const idx_t row_count;
    bool has_index;
    bool has_initial;
    bool is_volatile;
    const bool is_all_constant;
  };

  template<typename State>
  static std::unique_ptr<FunctionLocalState> InitLocalState(
    ExpressionState& state, const BoundFunctionExpression& expr,
    FunctionData* bind_data) {
    if (!bind_data ||
        expr.GetChildren()[0]->GetReturnType().id() == LogicalTypeId::SQLNULL) {
      return nullptr;
    }
    return std::make_unique<State>(
      state, downCast<ListLambdaBindData>(*bind_data), expr);
  }
};

}  // namespace duckdb
