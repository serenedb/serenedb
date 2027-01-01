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

#include "server/execution/order/order.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/order/top_n.hpp"
#include "server/execution/sort/sort.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
std::unique_ptr<LocalSourceState> PhysicalOrder::GetLocalSourceState(
  ExecutionContext& context, GlobalSourceState& gstate) const {
  auto lstate = sort.GetLocalSourceState(context, gstate);
  if (context.pipeline->GetScheduledThreads() == optional_idx(1)) {
    sort.ReadAhead(context.client, gstate, *lstate);
  }
  return lstate;
}

std::unique_ptr<GlobalSourceState> PhysicalOrder::GetGlobalSourceState(
  ClientContext& context, const OperatorPartitionInfo& partition_info) const {
  return sort.GetBatchedSourceState(*sink_state,
                                    partition_info.preferred_batch_size);
}

OperatorPartitionData PhysicalOrder::GetPartitionData(
  ExecutionContext& context, DataChunk& chunk, GlobalSourceState& gstate,
  LocalSourceState& lstate, const OperatorPartitionInfo& partition_info) const {
  if (partition_info.RequiresPartitionColumns()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(
        "PhysicalOrder::GetPartitionData: partition columns not supported"));
  }
  return sort.GetPartitionData(context, chunk, gstate, lstate, partition_info);
}

InsertionOrderPreservingMap<std::string> PhysicalOrder::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  if (const auto& top = sort.Top()) {
    PhysicalTopN::TopNParamsToString(result, top->limit, top->offset, orders);
  } else {
    result["__order_by__"] = absl::StrJoin(
      orders, "\n", [](std::string* out, const BoundOrderByNode& order) {
        absl::StrAppend(out, order.expression->ToString(), " ",
                        order.type == OrderType::DESCENDING ? "DESC" : "ASC");
      });
  }
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
