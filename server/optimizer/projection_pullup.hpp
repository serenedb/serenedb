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

#include "server/optimizer/column_binding_replacer.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

class Optimizer;
class LogicalOperator;

class ProjectionPullup : public LogicalOperatorVisitor {
 public:
  explicit ProjectionPullup(Optimizer& optimizer_p,
                            std::unique_ptr<LogicalOperator>& root)
    : optimizer(optimizer_p), root(root), path(own_path) {}

  void Optimize(std::unique_ptr<LogicalOperator>& op);
  void VisitOperator(std::unique_ptr<LogicalOperator>& op) override;

 private:
  ProjectionPullup(
    Optimizer& optimizer_p, std::unique_ptr<LogicalOperator>& root,
    std::vector<std::reference_wrapper<std::unique_ptr<LogicalOperator>>>&
      path_p)
    : optimizer(optimizer_p), root(root), path(path_p) {}

  Optimizer& optimizer;
  std::unique_ptr<LogicalOperator>& root;
  std::vector<std::reference_wrapper<LogicalOperator>> parents;
  std::vector<std::reference_wrapper<std::unique_ptr<LogicalOperator>>>
    own_path;
  std::vector<std::reference_wrapper<std::unique_ptr<LogicalOperator>>>& path;
  optional_ptr<LogicalOperator> known_output_of;
  optional_ptr<const std::vector<ColumnBinding>> known_output;
  optional_ptr<LogicalOperator> FindParent(LogicalOperator& target,
                                           LogicalOperator& current);
  void PopParents(const LogicalOperator& op);
  void VisitPathOperator(std::unique_ptr<LogicalOperator>& op);
  void OptimizeBelow(
    std::unique_ptr<LogicalOperator>& projection,
    optional_ptr<const std::vector<ColumnBinding>> child_bindings);
  void ReplaceAbove(ColumnBindingReplacer& replacer, LogicalOperator& replaced);
  void InsertProjectionBelowOp(std::unique_ptr<LogicalOperator>& op,
                               std::unique_ptr<LogicalOperator>& child,
                               bool reads_by_position);
  void ClearProjectionMapsAbove();
  void CanPullThrough(
    column_binding_map_t<std::unique_ptr<Expression>>& projection_map,
    bool keeps_failing_filters, bool& can_pull_through);
  void PullUpColrefProjection(std::unique_ptr<LogicalOperator>& op,
                              LogicalProjection& proj,
                              std::vector<ColumnBinding>& proj_bindings);
  void PullUpNonColrefProjection(std::unique_ptr<LogicalOperator>& op,
                                 LogicalProjection& proj,
                                 std::vector<ColumnBinding>& proj_bindings,
                                 idx_t pull_up_to_here);
};

}  // namespace duckdb
