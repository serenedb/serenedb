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

#include "server/execution/expression/executor.hpp"
#include "server/execution/partition_info.hpp"
#include "server/function/aggregate_function.hpp"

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
  explicit AggregateObject(BoundAggregateExpression* aggr)
    : AggregateObject(*aggr) {}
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
    std::span<BoundAggregateExpression* const> bindings);
  static bool AnyDependsOnOrder(
    std::span<const std::unique_ptr<Expression>> aggregates);
  static OperatorPartitionInfo RequiredPartitionInfo(
    std::span<const std::unique_ptr<Expression>> aggregates);
  static std::vector<column_t> BindPayload(
    std::span<const std::unique_ptr<Expression>> aggregates);
};

struct AggregateFilterData {
  AggregateFilterData(ClientContext& context, const Expression& filter_expr,
                      std::span<const LogicalType> payload_types);

  idx_t ApplyFilter(DataChunk& payload);

  ExpressionExecutor filter_executor;
  DataChunk filtered_payload;
  SelectionVector true_sel;
};

struct AggregateFilterDataSet {
  AggregateFilterDataSet() {}

  std::vector<std::unique_ptr<AggregateFilterData>> filter_data;

 public:
  void Initialize(ClientContext& context,
                  std::span<const AggregateObject> aggregates,
                  std::span<const LogicalType> payload_types);
  void Add(ClientContext& context, optional_ptr<const Expression> filter,
           std::span<const LogicalType> payload_types);

  AggregateFilterData& GetFilterData(idx_t aggr_idx);
};

}  // namespace duckdb
