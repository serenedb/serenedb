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

#include "iresearch/types/table_index.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/optimizer/type.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

class BoundAggregateExpression;
class ClientContext;
class LogicalAggregate;
class Optimizer;
class BaseStatistics;

enum class AggregateRewriteSourceType : uint8_t {
  INPUT,
  STAGE,
};

//! An input edge in an aggregate rewrite plan.
struct AggregateRewriteSource {
  static AggregateRewriteSource Input();
  static AggregateRewriteSource Stage(idx_t stage_index);

  bool operator==(const AggregateRewriteSource& other) const = default;

  AggregateRewriteSourceType type;
  idx_t stage_index;
};

//! One topologically ordered aggregate stage. Original group keys form the
//! prefix of every stage's groups.
struct AggregateRewriteStage {
  AggregateRewriteStage(TableIndex group_index_p, TableIndex aggregate_index_p,
                        std::vector<AggregateRewriteSource> sources_p,
                        std::vector<std::unique_ptr<Expression>> groups_p,
                        std::vector<std::unique_ptr<Expression>> aggregates_p)
    : group_index(group_index_p),
      aggregate_index(aggregate_index_p),
      sources(std::move(sources_p)),
      groups(std::move(groups_p)),
      aggregates(std::move(aggregates_p)) {}

  TableIndex group_index;
  TableIndex aggregate_index;
  std::vector<AggregateRewriteSource> sources;
  std::vector<std::unique_ptr<Expression>> groups;
  std::vector<std::unique_ptr<Expression>> aggregates;
};

//! An aggregate DAG. The result expression may reference the output of
//! result_stage.
struct AggregateRewritePlan {
  std::vector<AggregateRewriteStage> stages;
  idx_t result_stage = DConstants::INVALID_INDEX;
  std::unique_ptr<Expression> result;
};

struct AggregateRewriteInput {
  AggregateRewriteInput(ClientContext& context_p,
                        const BoundAggregateExpression& aggregate_p)
    : context(context_p), aggregate(aggregate_p) {}
  AggregateRewriteInput(Optimizer& optimizer, const LogicalAggregate& op,
                        const BoundAggregateExpression& aggregate);

  ClientContext& context;
  optional_ptr<Optimizer> optimizer;
  optional_ptr<const LogicalAggregate> op;
  const BoundAggregateExpression& aggregate;
};

//! Statistics exposed to a cost-based aggregate rewrite callback.
struct AggregateRewriteCostInput {
  AggregateRewriteCostInput(
    AggregateRewriteInput& rewrite_input_p, optional_idx input_cardinality_p,
    std::vector<optional_ptr<const BaseStatistics>> argument_statistics_p)
    : rewrite_input(rewrite_input_p),
      input_cardinality(input_cardinality_p),
      argument_statistics(std::move(argument_statistics_p)) {}

  AggregateRewriteInput& rewrite_input;
  optional_idx input_cardinality;
  std::vector<optional_ptr<const BaseStatistics>> argument_statistics;
};

//! Applies a direct aggregate callback and returns its replacement expression,
//! if any.
std::unique_ptr<Expression> TryDirectAggregateRewrite(
  AggregateRewriteInput& input);

struct FrequencyAggregateFinalizeInput {
  FrequencyAggregateFinalizeInput(AggregateRewriteInput& rewrite_input_p,
                                  TableIndex aggregate_index_p,
                                  std::unique_ptr<Expression> value_p,
                                  std::unique_ptr<Expression> frequency_p,
                                  std::unique_ptr<Expression> filter_p,
                                  std::unique_ptr<Expression> order_key_p)
    : rewrite_input(rewrite_input_p),
      aggregate_index(aggregate_index_p),
      value(std::move(value_p)),
      frequency(std::move(frequency_p)),
      filter(std::move(filter_p)),
      order_key(std::move(order_key_p)) {}

  AggregateRewriteInput& rewrite_input;
  TableIndex aggregate_index;
  std::unique_ptr<Expression> value;
  std::unique_ptr<Expression> frequency;
  std::unique_ptr<Expression> filter;
  std::unique_ptr<Expression> order_key;
};

struct FrequencyAggregateFinalizeResult {
  std::vector<std::unique_ptr<Expression>> aggregates;
  std::unique_ptr<Expression> result;
};

using frequency_aggregate_finalize_t =
  FrequencyAggregateFinalizeResult (*)(FrequencyAggregateFinalizeInput& input);

//! Builds the shared relational frequency stage and delegates the terminal
//! aggregates and projection to the function.
struct FrequencyAggregateRewrite {
  static std::unique_ptr<AggregateRewritePlan> Create(
    AggregateRewriteInput& input, bool ignore_nulls, bool retain_order,
    frequency_aggregate_finalize_t finalize);
};

}  // namespace duckdb
