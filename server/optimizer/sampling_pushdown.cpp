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

#include "server/optimizer/sampling_pushdown.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/limit.hpp"
#include "server/planner/operator/sample.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {

std::unique_ptr<LogicalOperator> SamplingPushdown::Optimize(
  std::unique_ptr<LogicalOperator> op) {
  if (op->type == LogicalOperatorType::LOGICAL_SAMPLE &&
      !op->children.empty() &&
      op->children[0]->type == LogicalOperatorType::LOGICAL_GET &&
      op->children[0]->children.empty()) {
    auto& sample_op = downCast<LogicalSample>(*op);
    auto& get = downCast<LogicalGet>(*op->children[0]);
    const auto& sample_options = *sample_op.sample_options;
    const bool has_filters =
      get.table_filters.HasFilters() || get.dynamic_filters;
    const bool can_push_system_sample =
      get.function.sampling_pushdown &&
      sample_options.method == SampleMethod::SYSTEM_SAMPLE && !has_filters;

    if (can_push_system_sample) {
      const bool is_row_count_sampling = !sample_options.is_percentage;
      int64_t row_limit = 0;
      if (is_row_count_sampling) {
        if (!sample_op.sample_options->seed.IsValid()) {
          sample_op.sample_options->SetSeed(
            sdb::ConnectionContext::Get(context)
              .random_engine.NextRandomInteger());
        }
        // For row-count sampling, calculate the sampling rate based on
        // estimated cardinality. Use EstimateCardinality which can query table
        // function stats if has_estimated_cardinality is not set.
        row_limit = sample_options.sample_size.GetValue<int64_t>();
        const idx_t estimated_card = get.EstimateCardinality(context);
        if (estimated_card > 0) {
          sample_op.sample_options->sample_rate =
            static_cast<double>(row_limit) /
            static_cast<double>(estimated_card);
        } else {
          sample_op.sample_options->sample_rate = 1.0;
        }
      }

      get.extra_info.sample_options = std::move(sample_op.sample_options);
      op = std::move(op->children[0]);

      if (is_row_count_sampling) {
        // Wrap with LIMIT to ensure exact row count and enable early stopping.
        // The pushdown sampling may oversample due to the distributed
        // chunk-based approach, so LIMIT ensures we stop as soon as the target
        // is reached.
        auto limit = std::make_unique<LogicalLimit>(
          BoundLimitNode::ConstantValue(row_limit), BoundLimitNode());
        limit->children.push_back(std::move(op));
        op = std::move(limit);
      }
    }
  }
  for (auto& child : op->children) {
    child = Optimize(std::move(child));
  }
  return op;
}

}  // namespace duckdb
