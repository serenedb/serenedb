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

#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/vector/row_mask.hpp"
#include "server/execution/debug_vector_verification.hpp"
#include "server/execution/expression/state.hpp"
#include "server/planner/bound_tokens.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

class Allocator;
class ClientContext;

class LazyColumns {
 public:
  virtual ~LazyColumns() = default;
  virtual bool Load(DataChunk& chunk, idx_t column, const SelectionVector* sel,
                    idx_t count, Vector& result) = 0;
};

//! ExpressionExecutor is responsible for executing a set of expressions and
//! storing the result in a data chunk
class ExpressionExecutor {
 public:
  explicit ExpressionExecutor(ClientContext& context);
  ExpressionExecutor(ClientContext& context, const Expression* expression);
  ExpressionExecutor(ClientContext& context, const Expression& expression);
  ExpressionExecutor(ClientContext& context,
                     std::span<const std::unique_ptr<Expression>> expressions);
  explicit ExpressionExecutor(ExpressionState& parent_p)
    : parent(parent_p.root.executor),
      debug_vector_verification(parent->debug_vector_verification) {}
  ExpressionExecutor(ExpressionState& parent, const Expression& expression);
  ExpressionExecutor(ExpressionExecutor&&) = delete;

  static constexpr idx_t MAX_FOLDED_VALUE_SIZE = 1 << 22;

  //! The expressions of the executor
  std::vector<const Expression*> expressions;
  //! The data chunk of the current physical operator, used to resolve
  //! column references and determines the output cardinality
  DataChunk* chunk = nullptr;

 public:
  bool HasContext() { return GetContextPtr(); }
  ClientContext& GetContext();
  optional_ptr<ClientContext> GetContextPtr() {
    return context || !parent ? context : parent->GetContextPtr();
  }
  Allocator& GetAllocator();

  //! Add an expression to the set of to-be-executed expressions of the executor
  void AddExpression(const Expression& expr);
  void ClearExpressions();

  //! Execute the set of expressions with the given input chunk and store the
  //! result in the output chunk
  void Execute(DataChunk* input, DataChunk& result);
  void Execute(DataChunk& input, DataChunk& result) { Execute(&input, result); }
  void Execute(DataChunk& result) { Execute(nullptr, result); }

  //! Execute the ExpressionExecutor and put the result in the result vector;
  //! this should only be used for expression executors with a single expression
  void ExecuteExpression(DataChunk& input, Vector& result);
  //! Execute the expression only on rows described by the 'sel', write to those
  //! same row indices in 'result'
  void ExecuteExpression(DataChunk& input, Vector& result,
                         const SelectionVector& sel, idx_t count);
  //! Execute the ExpressionExecutor and put the result in the result vector;
  //! this should only be used for expression executors with a single expression
  void ExecuteExpression(Vector& result);
  RowMask MatchExpression(DataChunk& input);
  RowMask MatchExpression(DataChunk& input,
                          optional_ptr<const SelectionVector> sel, idx_t count);
  //! Execute the ExpressionExecutor and generate a selection vector from all
  //! true values in the result; this should only be used with a single boolean
  //! expression
  idx_t SelectExpression(DataChunk& input, SelectionVector& sel) {
    return SelectExpression(input, sel, nullptr, input.size());
  }

  idx_t SelectExpression(DataChunk& input, SelectionVector& result_sel,
                         optional_ptr<SelectionVector> current_sel,
                         idx_t current_count);

  idx_t SelectExpression(DataChunk& input,
                         optional_ptr<SelectionVector> true_sel,
                         optional_ptr<SelectionVector> false_sel,
                         optional_ptr<SelectionVector> current_sel,
                         idx_t current_count);

  //! Execute the expression with index `expr_idx` and store the result in the
  //! result vector
  void ExecuteExpression(idx_t expr_idx, Vector& result);
  void ExecuteExpression(idx_t expr_idx, Vector& result,
                         const SelectionVector* sel, idx_t count);
  //! Evaluate a scalar expression and fold it into a single value
  static Value EvaluateScalar(ClientContext& context, const Expression& expr,
                              bool allow_unfoldable = false);
  enum class FoldResult : uint8_t {
    FOLDED,
    TOO_LARGE,
    THROWS,
  };
  static FoldResult EvaluateFoldable(ClientContext& context,
                                     const Expression& expr, Value& result,
                                     idx_t max_size = MAX_FOLDED_VALUE_SIZE);
  static bool TryEvaluateFoldable(ClientContext& context,
                                  const Expression& expr, Value& result,
                                  idx_t max_size = MAX_FOLDED_VALUE_SIZE) {
    return EvaluateFoldable(context, expr, result, max_size) ==
           FoldResult::FOLDED;
  }

  //! Initialize the state of a given expression
  static std::unique_ptr<ExpressionState> InitializeState(
    const Expression& expr, ExpressionExecutorState& state);

  void SetChunk(DataChunk* chunk) { this->chunk = chunk; }
  void SetChunk(DataChunk& chunk) { SetChunk(&chunk); }

  std::vector<std::unique_ptr<ExpressionExecutorState>>& GetStates() {
    return states;
  }

  void ExecuteArgument(ExpressionState& state, idx_t child,
                       const SelectionVector* sel, idx_t count, Vector& result);
  bool ExecuteUndecided(ExpressionState& state, idx_t operand,
                        UndecidedRows& rows, const Vector& decided,
                        const SelectionVector* sel, idx_t count);

  optional_ptr<LazyColumns> lazy_columns;

 protected:
  void Initialize(const Expression& expr, ExpressionExecutorState& state);

  static std::unique_ptr<ExpressionState> InitializeState(
    const BoundReferenceExpression& expr, ExpressionExecutorState& state);
  static std::unique_ptr<ExpressionState> InitializeState(
    const BoundCaseExpression& expr, ExpressionExecutorState& state);
  static std::unique_ptr<ExpressionState> InitializeState(
    const BoundConjunctionExpression& expr, ExpressionExecutorState& state);
  static std::unique_ptr<ExpressionState> InitializeState(
    const BoundConstantExpression& expr, ExpressionExecutorState& state);
  static std::unique_ptr<ExpressionState> InitializeState(
    const BoundFunctionExpression& expr, ExpressionExecutorState& state);
  static std::unique_ptr<ExpressionState> InitializeState(
    const BoundLambdaExpression& expr, ExpressionExecutorState& state);
  static std::unique_ptr<ExpressionState> InitializeState(
    const BoundOperatorExpression& expr, ExpressionExecutorState& state);
  static std::unique_ptr<ExpressionState> InitializeCoalesce(
    const BoundOperatorExpression& expr, ExpressionExecutorState& state);
  static std::unique_ptr<ExpressionState> InitializeState(
    const BoundParameterExpression& expr, ExpressionExecutorState& state);

  void Execute(const Expression& expr, ExpressionState* state,
               const SelectionVector* sel, idx_t count, Vector& result);

  void Execute(const BoundCaseExpression& expr, ExpressionState* state,
               const SelectionVector* sel, idx_t count, Vector& result);
  void ExecuteCoalesce(ExpressionState& state, const SelectionVector* sel,
                       idx_t count, Vector& result);
  void Execute(const BoundConjunctionExpression& expr, ExpressionState* state,
               const SelectionVector* sel, idx_t count, Vector& result);
  void Execute(const BoundConstantExpression& expr, ExpressionState* state,
               const SelectionVector* sel, idx_t count, Vector& result);
  void Execute(const BoundFunctionExpression& expr, ExpressionState* state,
               const SelectionVector* sel, idx_t count, Vector& result);
  void Execute(const BoundLambdaExpression& expr, ExpressionState* state,
               const SelectionVector* sel, idx_t count, Vector& result);
  void Execute(const BoundOperatorExpression& expr, ExpressionState* state,
               const SelectionVector* sel, idx_t count, Vector& result);
  void Execute(const BoundParameterExpression& expr, ExpressionState* state,
               const SelectionVector* sel, idx_t count, Vector& result);
  void Execute(const BoundReferenceExpression& expr, ExpressionState* state,
               const SelectionVector* sel, idx_t count, Vector& result);

  const Vector& Column(idx_t index) const {
    return dictionary_entries ? *dictionary_entries : chunk->data[index];
  }
  optional_ptr<const Vector> DictionaryColumn(const Expression& expr,
                                              ExpressionState& state) const;
  bool TryExecuteOnDictionary(const Expression& expr, ExpressionState& state,
                              const Vector& column, const SelectionVector* sel,
                              idx_t count, Vector& result);

  bool RunsOnAllRows(const OperandState& state, idx_t operand,
                     idx_t needed_rows, idx_t row_count) const;
  RowMask Match(const Expression& expr, ExpressionState& state,
                const SelectionVector* sel, idx_t count);
  RowMask Match(const BoundFunctionExpression& expr, ExpressionState& state,
                const SelectionVector* sel, idx_t count);
  RowMask Match(const BoundConjunctionExpression& expr, ExpressionState& state,
                const SelectionVector* sel, const RowMask& among);
  RowMask MatchOperand(OperandState& state, idx_t operand,
                       const SelectionVector* sel, const RowMask& among);

  //! Verify that the output of a step in the ExpressionExecutor is correct
  void Verify(const Expression& expr, Vector& result, idx_t count);

  void FillNested(const Vector& vector, Vector& result,
                  const SelectionVector& sel, sel_t count);
  void FillSwitch(const Vector& vector, Vector& result,
                  const SelectionVector& sel, sel_t count);

 private:
  class Switch;

  //! Client context
  optional_ptr<ClientContext> context;
  optional_ptr<ExpressionExecutor> parent;
  //! The states of the expression executor; this holds any intermediates and
  //! temporary states of expressions
  std::vector<std::unique_ptr<ExpressionExecutorState>> states;
  optional_ptr<const Vector> dictionary_entries;
  DebugVectorVerification debug_vector_verification =
    DebugVectorVerification::NONE;

 private:
  ExpressionState* RootState(idx_t expr_idx);
};

}  // namespace duckdb
