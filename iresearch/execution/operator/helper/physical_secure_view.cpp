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

#include "iresearch/execution/operator/helper/physical_secure_view.hpp"

#include <absl/strings/str_join.h>

#include "iresearch/common/render_tree.hpp"

namespace duckdb {

PhysicalSecureView::PhysicalSecureView(
  PhysicalPlan& physical_plan, PhysicalOperator& child, std::string view_name_p,
  std::vector<std::string> pushed_filters_p, idx_t estimated_cardinality,
  bool hides_estimate_p)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::SECURE_VIEW,
                     child.GetTypes(), estimated_cardinality),
    view_name(std::move(view_name_p)),
    pushed_filters(std::move(pushed_filters_p)),
    hides_estimate(hides_estimate_p) {
  children.push_back(child);
}

OperatorResultType PhysicalSecureView::Execute(ExecutionContext& context,
                                               DataChunk& input,
                                               DataChunk& chunk,
                                               GlobalOperatorState& gstate,
                                               OperatorState& state) const {
  chunk.Reference(input);
  return OperatorResultType::NEED_MORE_INPUT;
}

InsertionOrderPreservingMap<std::string> PhysicalSecureView::ParamsToString()
  const {
  InsertionOrderPreservingMap<std::string> result;
  result["View"] = view_name;
  if (!pushed_filters.empty()) {
    result["Filters"] = absl::StrJoin(pushed_filters, "\n");
  }
  if (hides_estimate) {
    result[RenderTreeNode::ESTIMATED_CARDINALITY] =
      RenderTreeNode::HIDDEN_ESTIMATE;
  } else {
    SetEstimatedCardinality(result, estimated_cardinality);
  }
  return result;
}

}  // namespace duckdb
