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

#include "server/planner/operator/sample.hpp"

#include <magic_enum/magic_enum.hpp>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/filter/limit.hpp"
#include "server/execution/filter/streaming_limit.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/execution/sample/reservoir_sample.hpp"
#include "server/execution/sample/streaming_sample.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalSample& op) {
  D_ASSERT(op.children.size() == 1);
  // Only reached when a LogicalSample survives optimization. Sampling pushdown
  // removes LogicalSample over a plain table GET, so that path uses
  // LogicalLimit + scan instead and never hits the row-count LIMIT wrap below
  // for the same sample.

  // For SYSTEM_SAMPLE with row count, we need to get the child's estimated
  // cardinality BEFORE calling CreatePlan (which consumes the child).
  idx_t child_cardinality = 0;
  if (op.sample_options->method == SampleMethod::SYSTEM_SAMPLE &&
      !op.sample_options->is_percentage) {
    auto& first_child = *op.children[0];
    child_cardinality = first_child.EstimateCardinality(context);
  }

  auto& plan = CreatePlan(*op.children[0]);

  switch (op.sample_options->method) {
    case SampleMethod::RESERVOIR_SAMPLE: {
      const auto fills_vectors =
        op.sample_options->repeatable &&
        OrderPreservationRecursive(plan) == OrderPreservationType::FIXED_ORDER;
      auto& sample =
        Make<PhysicalReservoirSample>(op.types, std::move(op.sample_options),
                                      op.estimated_cardinality, fills_vectors);
      sample.children.push_back(plan);
      return sample;
    }
    case SampleMethod::BERNOULLI_SAMPLE: {
      if (!op.sample_options->is_percentage) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_TABLESAMPLE_ARGUMENT),
          ERR_MSG("Sample method ",
                  magic_enum::enum_name(op.sample_options->method),
                  " cannot be used with a discrete sample count, either switch "
                  "to reservoir sampling or use a sample_size"));
      }
      auto& sample = Make<PhysicalStreamingSample>(
        op.types, std::move(op.sample_options), op.estimated_cardinality);
      sample.children.push_back(plan);
      return sample;
    }
    case SampleMethod::SYSTEM_SAMPLE: {
      const bool is_percentage = op.sample_options->is_percentage;
      int64_t rows = 0;
      if (!is_percentage) {
        rows = op.sample_options->sample_size.GetValue<int64_t>();
        // To ensure consistency between optimized and unoptimized paths,
        // we calculate the rate based on the estimated cardinality of the
        // child.
        if (child_cardinality > 0) {
          op.sample_options->sample_rate =
            static_cast<double>(rows) / static_cast<double>(child_cardinality);
        } else {
          op.sample_options->sample_rate = 1.0;
        }
      }

      auto& sample = Make<PhysicalStreamingSample>(
        op.types, std::move(op.sample_options), op.estimated_cardinality);
      sample.children.push_back(plan);

      if (!is_percentage) {
        // Mirror sampling_pushdown.cpp: cap row count when LogicalSample is
        // still present. As the sampling operator uses a distributed
        // chunk-based approach it may oversample, so we wrap it with a LIMIT to
        // ensure we stop as soon as the target is reached This also happens
        // when no estimated cardinality is available.
        auto limit_val = BoundLimitNode::ConstantValue(rows);
        auto offset_val = BoundLimitNode();
        // PhysicalLimit requires batch-index support from the pipeline source.
        // Sources like CTE scans don't provide it, so fall back to a streaming
        // limit which has no such requirement.
        const bool preserve_order = PreserveInsertionOrder(sample);
        if (preserve_order && UseBatchIndex(sample)) {
          auto& limit = Make<PhysicalLimit>(op.types, std::move(limit_val),
                                            std::move(offset_val),
                                            op.estimated_cardinality);
          limit.children.push_back(sample);
          return limit;
        }
        auto& limit = Make<PhysicalStreamingLimit>(
          op.types, std::move(limit_val), std::move(offset_val),
          op.estimated_cardinality, !preserve_order);
        limit.children.push_back(sample);
        return limit;
      }
      return sample;
    }
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unimplemented sample method"));
  }
}

}  // namespace duckdb
