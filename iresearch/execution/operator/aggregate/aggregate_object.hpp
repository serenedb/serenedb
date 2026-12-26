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

#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/aggregate_function.hpp"

namespace duckdb {

class BoundAggregateExpression;
class BoundWindowExpression;

struct FunctionDataWrapper {
  explicit FunctionDataWrapper(std::unique_ptr<FunctionData> function_data_p)
    : function_data(std::move(function_data_p)) {}

  std::unique_ptr<FunctionData> function_data;
};

struct AggregateObject {  // NOLINT: work-around bug in clang-tidy
  AggregateObject(BoundAggregateFunction function, FunctionData* bind_data,
                  idx_t child_count, idx_t payload_size,
                  AggregateType aggr_type, PhysicalType return_type,
                  optional_ptr<const Expression> filter = nullptr);
  explicit AggregateObject(BoundAggregateExpression& aggr);
  explicit AggregateObject(BoundAggregateExpression* aggr);
  explicit AggregateObject(const BoundWindowExpression& window);

  FunctionData* GetFunctionData() const {
    return bind_data_wrapper ? bind_data_wrapper->function_data.get() : nullptr;
  }

  BoundAggregateFunction function;
  std::shared_ptr<FunctionDataWrapper> bind_data_wrapper;
  idx_t child_count;
  idx_t payload_size;
  AggregateType aggr_type;
  PhysicalType return_type;
  optional_ptr<const Expression> filter = nullptr;

 public:
  bool IsDistinct() const { return aggr_type == AggregateType::DISTINCT; }
  static std::vector<AggregateObject> CreateAggregateObjects(
    const std::vector<BoundAggregateExpression*>& bindings);
  //! One list for an operator and for the states of its aggregates, which can
  //! outlive it
  static std::shared_ptr<const std::vector<AggregateObject>> CreateShared(
    const std::vector<std::unique_ptr<Expression>>& expressions);
};

struct AggregateFilterData {
  AggregateFilterData(ClientContext& context, const Expression& filter_expr,
                      const std::vector<LogicalType>& payload_types);

  idx_t ApplyFilter(DataChunk& payload);

  ExpressionExecutor filter_executor;
  DataChunk filtered_payload;
  SelectionVector true_sel;
};

struct AggregateFilterDataSet {
  AggregateFilterDataSet();

  std::vector<std::unique_ptr<AggregateFilterData>> filter_data;

 public:
  void Initialize(ClientContext& context,
                  const std::vector<AggregateObject>& aggregates,
                  const std::vector<LogicalType>& payload_types);

  AggregateFilterData& GetFilterData(idx_t aggr_idx);
};

}  // namespace duckdb
