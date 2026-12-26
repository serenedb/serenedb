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

#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_any_join.hpp"
#include "iresearch/planner/operator/logical_build_index.hpp"
#include "iresearch/planner/operator/logical_column_data_get.hpp"
#include "iresearch/planner/operator/logical_command.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_dependent_join.hpp"
#include "iresearch/planner/operator/logical_copy_to_file.hpp"
#include "iresearch/planner/operator/logical_cross_product.hpp"
#include "iresearch/planner/operator/logical_cte.hpp"
#include "iresearch/planner/operator/logical_cteref.hpp"
#include "iresearch/planner/operator/logical_delete.hpp"
#include "iresearch/planner/operator/logical_delim_get.hpp"
#include "iresearch/planner/operator/logical_distinct.hpp"
#include "iresearch/planner/operator/logical_dummy_scan.hpp"
#include "iresearch/planner/operator/logical_empty_result.hpp"
#include "iresearch/planner/operator/logical_execute.hpp"
#include "iresearch/planner/operator/logical_explain.hpp"
#include "iresearch/planner/operator/logical_expression_get.hpp"
#include "iresearch/planner/operator/logical_extension_operator.hpp"
#include "iresearch/planner/operator/logical_fill_table.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_insert.hpp"
#include "iresearch/planner/operator/logical_join.hpp"
#include "iresearch/planner/operator/logical_limit.hpp"
#include "iresearch/planner/operator/logical_lookup_join.hpp"
#include "iresearch/planner/operator/logical_materialized_cte.hpp"
#include "iresearch/planner/operator/logical_merge_into.hpp"
#include "iresearch/planner/operator/logical_order.hpp"
#include "iresearch/planner/operator/logical_pivot.hpp"
#include "iresearch/planner/operator/logical_positional_join.hpp"
#include "iresearch/planner/operator/logical_pragma.hpp"
#include "iresearch/planner/operator/logical_prepare.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/operator/logical_recursive_cte.hpp"
#include "iresearch/planner/operator/logical_reset.hpp"
#include "iresearch/planner/operator/logical_sample.hpp"
#include "iresearch/planner/operator/logical_secure_view.hpp"
#include "iresearch/planner/operator/logical_set.hpp"
#include "iresearch/planner/operator/logical_set_operation.hpp"
#include "iresearch/planner/operator/logical_top_n.hpp"
#include "iresearch/planner/operator/logical_trigger.hpp"
#include "iresearch/planner/operator/logical_unnest.hpp"
#include "iresearch/planner/operator/logical_update.hpp"
#include "iresearch/planner/operator/logical_window.hpp"
