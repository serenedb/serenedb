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

#include "server/optimizer/type.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/optimizer/optimizer.hpp"

namespace duckdb {

struct DefaultOptimizerType {
  const char* name;
  OptimizerType type;
};

static const DefaultOptimizerType internal_optimizer_types[] = {
  {"expression_rewriter", OptimizerType::EXPRESSION_REWRITER},
  {"filter_pullup", OptimizerType::FILTER_PULLUP},
  {"filter_pushdown", OptimizerType::FILTER_PUSHDOWN},
  {"empty_result_pullup", OptimizerType::EMPTY_RESULT_PULLUP},
  {"cte_filter_pusher", OptimizerType::CTE_FILTER_PUSHER},
  {"regex_range", OptimizerType::REGEX_RANGE},
  {"in_clause", OptimizerType::IN_CLAUSE},
  {"join_order", OptimizerType::JOIN_ORDER},
  {"domain_elimination", OptimizerType::DOMAIN_ELIMINATION},
  {"unnest_rewriter", OptimizerType::UNNEST_REWRITER},
  {"unused_columns", OptimizerType::UNUSED_COLUMNS},
  {"statistics_propagation", OptimizerType::STATISTICS_PROPAGATION},
  {"common_subexpressions", OptimizerType::COMMON_SUBEXPRESSIONS},
  {"common_aggregate", OptimizerType::COMMON_AGGREGATE},
  {"column_lifetime", OptimizerType::COLUMN_LIFETIME},
  {"limit_pushdown", OptimizerType::LIMIT_PUSHDOWN},
  {"row_group_pruner", OptimizerType::ROW_GROUP_PRUNER},
  {"top_n", OptimizerType::TOP_N},
  {"top_n_window_elimination", OptimizerType::TOP_N_WINDOW_ELIMINATION},
  {"build_side_probe_side", OptimizerType::BUILD_SIDE_PROBE_SIDE},
  {"compressed_materialization", OptimizerType::COMPRESSED_MATERIALIZATION},
  {"duplicate_groups", OptimizerType::DUPLICATE_GROUPS},
  {"reorder_filter", OptimizerType::REORDER_FILTER},
  {"sampling_pushdown", OptimizerType::SAMPLING_PUSHDOWN},
  {"join_filter_pushdown", OptimizerType::JOIN_FILTER_PUSHDOWN},
  {"materialized_cte", OptimizerType::MATERIALIZED_CTE},
  {"aggregate_function_rewriter", OptimizerType::AGGREGATE_FUNCTION_REWRITER},
  {"late_materialization", OptimizerType::LATE_MATERIALIZATION},
  {"cte_inlining", OptimizerType::CTE_INLINING},
  {"common_subplan", OptimizerType::COMMON_SUBPLAN},
  {"join_elimination", OptimizerType::JOIN_ELIMINATION},
  {"window_self_join", OptimizerType::WINDOW_SELF_JOIN},
  {"projection_pullup", OptimizerType::PROJECTION_PULLUP},
  {"outer_join_simplification", OptimizerType::OUTER_JOIN_SIMPLIFICATION},
  {"window_rewriter", OptimizerType::ROW_NUMBER_REWRITER},
  {"partitioned_execution", OptimizerType::PARTITIONED_EXECUTION},
  {"partial_aggregate_pushdown", OptimizerType::PARTIAL_AGGREGATE_PUSHDOWN},
  {"semi_join_reduction", OptimizerType::SEMI_JOIN_REDUCTION},
  {"remote_pushdown", OptimizerType::REMOTE_PUSHDOWN},
  {"grouping_sets", OptimizerType::GROUPING_SETS},
  {"type_pushdown", OptimizerType::TYPE_PUSHDOWN},
  {"scalar_fn_pushdown", OptimizerType::SCALAR_FN_PUSHDOWN},
  {"distinct_aggregate_rewrite", OptimizerType::DISTINCT_AGGREGATE_REWRITE},
  {"aggregate_reuse", OptimizerType::AGGREGATE_REUSE},
  {"projection_placement", OptimizerType::PROJECTION_PLACEMENT},
  {"redundant_order_keys", OptimizerType::REDUNDANT_ORDER_KEYS},
  {"search_constant_folding", OptimizerType::SEARCH_CONSTANT_FOLDING},
  {"search_call_rewrite", OptimizerType::SEARCH_CALL_REWRITE},
  {"search_scan_finish", OptimizerType::SEARCH_SCAN_FINISH},
  {"postgres_pushdown", OptimizerType::POSTGRES_PUSHDOWN},
  {"spatial_join", OptimizerType::SPATIAL_JOIN},
  {"clickhouse_pushdown", OptimizerType::CLICKHOUSE_PUSHDOWN},
  {nullptr, OptimizerType::INVALID}};

std::string_view OptimizerTypeToString(OptimizerType type) {
  for (idx_t i = 0; internal_optimizer_types[i].name; i++) {
    if (internal_optimizer_types[i].type == type) {
      return internal_optimizer_types[i].name;
    }
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Invalid optimizer type"));
}

std::vector<std::string> ListAllOptimizers() {
  std::vector<std::string> result;
  for (idx_t i = 0; internal_optimizer_types[i].name; i++) {
    result.emplace_back(internal_optimizer_types[i].name);
  }
  return result;
}

OptimizerType OptimizerTypeFromString(std::string_view str) {
  for (idx_t i = 0; internal_optimizer_types[i].name; i++) {
    if (internal_optimizer_types[i].name == str) {
      return internal_optimizer_types[i].type;
    }
  }
  // optimizer not found, construct candidate list
  std::vector<std::string> optimizer_names;
  for (idx_t i = 0; internal_optimizer_types[i].name; i++) {
    optimizer_names.emplace_back(internal_optimizer_types[i].name);
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("Optimizer type \"", str, "\" not recognized\n",
                          StringUtil::CandidatesErrorMessage(
                            optimizer_names, str, "Candidate optimizers")));
}

}  // namespace duckdb
