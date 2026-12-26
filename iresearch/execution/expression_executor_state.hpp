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

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/function/function.hpp"

namespace duckdb {

class Expression;
class BoundFunctionExpression;
class ExpressionExecutor;
struct ExpressionExecutorState;
struct FunctionLocalState;

struct ExpressionState {
  ExpressionState(const Expression& expr, ExpressionExecutorState& root);
  virtual ~ExpressionState() = default;

  const Expression& expr;
  ExpressionExecutorState& root;
  std::vector<std::unique_ptr<ExpressionState>> child_states;
  std::vector<LogicalType> types;
  DataChunk intermediate_chunk;
  std::vector<bool> initialize;

 public:
  void AddChild(const Expression& child_expr);
  void Finalize();
  Allocator& GetAllocator();
  bool HasContext();
  ClientContext& GetContext();
  void InterruptCheck();

  void Verify(ExpressionExecutorState& root);

  //! Reset any cached dictionary expression states in this expression state and
  //! its children
  virtual void ResetDictionaryStates();

 public:
  template<typename TARGET>
  TARGET& Cast() {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<TARGET&>(*this);
  }
  template<typename TARGET>
  const TARGET& Cast() const {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<const TARGET&>(*this);
  }
};

struct ExecuteFunctionState : public ExpressionState {
 public:
  ExecuteFunctionState(const Expression& expr, ExpressionExecutorState& root);
  ~ExecuteFunctionState() override;

 public:
  static optional_ptr<FunctionLocalState> GetFunctionState(
    ExpressionState& state) {
    return state.Cast<ExecuteFunctionState>().local_state.get();
  }

  bool TryExecuteDictionaryExpression(const BoundFunctionExpression& expr,
                                      DataChunk& args, ExpressionState& state,
                                      Vector& result);
  bool MayExecuteDictionaryExpression(const DataChunk& args);

  void ResetDictionaryStates() override;

 public:
  std::unique_ptr<FunctionLocalState> local_state;
  const SelectionVector* input_sel = nullptr;

 private:
  void ResolveDictionaryInput();

 private:
  bool dictionary_input_resolved = false;
  //! The column index of the "unary" input column that may be a dictionary
  //! vector Only valid when the expression is eligible for the dictionary
  //! expression optimization This is the case when the input is "practically
  //! unary", i.e., only one non-const input column
  optional_idx input_col_idx;
  //! Vector holding the expression executed on the entire dictionary
  std::shared_ptr<DictionaryEntry> output_dictionary;
  //! ID of the input dictionary Vector
  std::string current_input_dictionary_id;
  std::string failed_input_dictionary_id;
};

struct UndecidedRows {
  explicit UndecidedRows(const Expression& expr);

  idx_t Select(const Vector& decided, const SelectionVector* sel, idx_t count);

  const bool deciding_value;
  std::vector<bool> guarded;
  SelectionVector input;
  SelectionVector positions;
};

struct ExpressionExecutorState {
  ExpressionExecutorState();

  std::unique_ptr<ExpressionState> root_state;
  ExpressionExecutor* executor = nullptr;

  void Verify();
};

}  // namespace duckdb
