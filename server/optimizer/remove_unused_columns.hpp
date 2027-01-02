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

#include <absl/functional/function_ref.h>

#include <vector>

#include "iresearch/types/column_index.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "server/optimizer/column_binding_replacer.hpp"
#include "server/optimizer/column_index_map.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/operator/visitor.hpp"

namespace duckdb {

class Binder;
class BoundColumnRefExpression;
class ClientContext;
class LogicalColumnDataGet;
class LogicalRecursiveCTE;
class LogicalSecureView;
class LogicalWrite;
class Optimizer;

struct ReferencedExtractComponent {
 public:
  explicit ReferencedExtractComponent(std::unique_ptr<Expression>& extract)
    : extract(extract) {}

 public:
  //! The extract expression in the chain of extracts (i.e:
  //! s.my_field.my_nested_field has 2 components)
  std::unique_ptr<Expression>& extract;
  //! (Optionally) the cast on top of the extract
  optional_ptr<std::unique_ptr<Expression>> cast;
};

struct ReferencedStructExtract {
 public:
  ReferencedStructExtract(std::vector<ReferencedExtractComponent> components,
                          idx_t bindings_idx, ColumnIndex&& path)
    : bindings_idx(bindings_idx),
      components(std::move(components)),
      extract_path(std::move(path)) {}

 public:
  //! The index into the 'bindings' of the ReferencedColumn that is the child of
  //! this struct_extract
  idx_t bindings_idx;
  //! The struct extract components, in order from root to leaf
  std::vector<ReferencedExtractComponent> components;
  //! The ColumnIndex with a path that matches this struct extract
  ColumnIndex extract_path;
};

enum class PushdownExtractSupport : uint8_t {
  UNCHECKED,
  DISABLED,
  ENABLED,
};

class ReferencedColumn {
 public:
  void AddPath(const ColumnIndex& path);

 public:
  //! The BoundColumnRefExpressions in the operator that reference the same
  //! ColumnBinding
  std::vector<std::reference_wrapper<BoundColumnRefExpression>> bindings;
  std::vector<ReferencedStructExtract> struct_extracts;
  std::vector<ColumnIndex> child_columns;
  //! Whether we can create a pushdown extract for the children of this column
  //! (if any)
  PushdownExtractSupport supports_pushdown_extract =
    PushdownExtractSupport::UNCHECKED;
  //! Map from extract path to the binding created for it (if pushdown extract)
  column_index_set unique_paths;
};

enum class BaseColumnPrunerMode : uint8_t {
  DEFAULT,
  //! Any child reference disables PUSHDOWN_EXTRACT for the parent column
  DISABLE_PUSHDOWN_EXTRACT,
};

struct MaterializedCTEInfo {
 public:
  column_binding_map_t<ReferencedColumn> column_references;
  irs::containers::FlatHashSet<TableIndex> expected_readers;
  irs::containers::FlatHashSet<TableIndex> seen_readers;
  optional_ptr<const LogicalOperator> definition;
  bool everything_referenced = true;
};

enum class RemoveUnusedColumnsMode : uint8_t {
  APPLY,
  ANALYZE,
};

class BaseColumnPruner : public LogicalOperatorVisitor {
 protected:
  void VisitExpression(std::unique_ptr<Expression>* expression) override;

  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override;
  std::unique_ptr<Expression> VisitReplace(
    BoundReferenceExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override;

 protected:
  //! Add a reference to the column in its entirety
  void AddBinding(BoundColumnRefExpression& col);
  //! Add a reference to a sub-section of the column
  ReferencedColumn& AddBinding(BoundColumnRefExpression& col,
                               ColumnIndex child_column);
  //! Add a reference to a sub-section of the column used in a struct extract,
  //! with the parent expression
  void AddBinding(BoundColumnRefExpression& col, ColumnIndex child_column,
                  const std::vector<ReferencedExtractComponent>& parent);
  //! Perform a replacement of the ColumnBinding, iterating over all the
  //! currently found column references and replacing the bindings ret: The
  //! amount of bindings created
  idx_t ReplaceBinding(ColumnBinding current_binding,
                       ColumnBinding new_binding);

  bool HandleExtractExpression(
    std::unique_ptr<Expression>* expression,
    optional_ptr<std::unique_ptr<Expression>> cast_expression = nullptr);

  bool HandleFieldExtract(std::unique_ptr<Expression>& expr, ColumnIndex field,
                          optional_ptr<BoundColumnRefExpression>& colref,
                          std::reference_wrapper<ColumnIndex>& path_ref,
                          std::vector<ReferencedExtractComponent>& expressions);
  bool HandleExtractRecursive(
    std::unique_ptr<Expression>& expr,
    optional_ptr<BoundColumnRefExpression>& colref,
    std::reference_wrapper<ColumnIndex>& path_ref,
    std::vector<ReferencedExtractComponent>& expressions);

 private:
  void MergeChildColumns(std::vector<ColumnIndex>& current_child_columns,
                         ColumnIndex& new_child_column);

 protected:
  //! The map of column references
  column_binding_map_t<ReferencedColumn> column_references;
  bool moves_failing_casts = false;

 private:
  //! The current mode of the pruner, enables/disables certain behaviors
  BaseColumnPrunerMode mode = BaseColumnPrunerMode::DEFAULT;
};

//! The RemoveUnusedColumns optimizer traverses the logical operator tree and
//! removes any columns that are not required
class RemoveUnusedColumns : public BaseColumnPruner {
 public:
  explicit RemoveUnusedColumns(Optimizer& optimizer);
  RemoveUnusedColumns(RemoveUnusedColumns& parent, bool is_root,
                      bool repeats_matter = true)
    : everything_referenced(is_root),
      allow_missing_cte_references(parent.allow_missing_cte_references),
      repeats_matter(repeats_matter),
      mode(parent.mode),
      optimizer(parent.optimizer),
      binder(parent.binder),
      context(parent.context),
      root(parent.root) {}

  void VisitOperator(std::unique_ptr<LogicalOperator>& op) override;
  bool RemovedCTEReaders() const { return removed_cte_readers; }
  bool HasUnreadDistinctGroups() const { return has_unread_distinct_groups; }

 private:
  //! Whether or not all the columns are referenced. This happens in the case of
  //! the root expression (because the output implicitly refers all the columns
  //! below it)
  bool everything_referenced;
  bool allow_missing_cte_references = false;
  bool repeats_matter = true;
  bool removed_cte_readers = false;
  bool has_unread_distinct_groups = false;
  RemoveUnusedColumnsMode mode = RemoveUnusedColumnsMode::APPLY;
  Optimizer& optimizer;
  Binder& binder;
  ClientContext& context;

  RemoveUnusedColumns& root;
  std::unique_ptr<irs::containers::NodeHashMap<TableIndex, MaterializedCTEInfo>>
    root_cte_map;
  irs::containers::FlatHashMap<TableIndex,
                               irs::containers::FlatHashSet<TableIndex>>
    cte_readers;
  optional_ptr<LogicalOperator> cte_region;
  irs::containers::FlatHashMap<TableIndex,
                               irs::containers::FlatHashSet<ProjectionIndex>>
    pending_cte_ref_pruning;
  column_binding_map_t<std::vector<ColumnBinding>> projection_map_replacements;
  struct PrunedViewColumn {
    ColumnBinding binding;
    //! Expression over the previous binding; nullptr for a rename.
    std::unique_ptr<Expression> expression;
  };
  std::vector<std::reference_wrapper<LogicalSecureView>> active_secure_views;
  column_binding_map_t<std::vector<PrunedViewColumn>> secure_view_replacements;

 private:
  void PruneOperator(std::unique_ptr<LogicalOperator>& op_ref);
  void VisitRowExpressions(LogicalOperator& op);
  void PruneCTEReferences(
    LogicalOperator& subtree,
    const irs::containers::FlatHashMap<
      TableIndex, irs::containers::FlatHashSet<ProjectionIndex>>& pruned,
    bool apply_secure_views);
  template<typename T>
  void ClearUnusedExpressions(std::vector<T>& list, TableIndex table_idx,
                              bool replace = true);
  void ReferenceVolatile(
    const std::vector<std::unique_ptr<Expression>>& expressions,
    TableIndex table_idx);
  void RecordSecureViewReplacement(
    ColumnBinding old_binding, ColumnBinding new_binding,
    std::unique_ptr<Expression> expression = nullptr);
  void ApplySecureViewReplacements();
  void RemoveColumnsFromLogicalColumnDataGet(LogicalColumnDataGet& get);
  void RemoveColumnsFromLogicalGet(LogicalGet& get,
                                   std::unique_ptr<LogicalOperator>& op_ref);
  void VisitSecureView(LogicalSecureView& view);
  bool PruneReturned(LogicalWrite& write);
  void CheckPushdownExtract(LogicalOperator& op);
  void RewriteExpressions(std::vector<std::unique_ptr<Expression>>& source,
                          TableIndex table_index, idx_t expression_count);
  void GatherRecursiveDependencies(
    std::unique_ptr<LogicalOperator>& bottom, TableIndex cte_index,
    const irs::containers::FlatHashSet<ProjectionIndex>& required_columns,
    irs::containers::FlatHashSet<ProjectionIndex>& recursive_dependencies);
  bool ComputeRecursiveRequiredColumns(
    LogicalRecursiveCTE& rec,
    irs::containers::FlatHashSet<ProjectionIndex>& required_columns);
  void ApplyRecursiveProjections(
    LogicalRecursiveCTE& rec,
    const irs::containers::FlatHashSet<ProjectionIndex>& required_columns);
  std::vector<ReplacementBinding> RewriteRecursiveCTEReferences(
    LogicalRecursiveCTE& rec,
    const irs::containers::FlatHashSet<ProjectionIndex>& required_columns);
  bool TryPruneRecursiveCTE(LogicalRecursiveCTE& rec);
  void VisitPrunableChildren(LogicalOperator& op);
  bool RepeatsMatterBelow(const LogicalOperator& op, idx_t child) const;
  bool HasEffects(const LogicalOperator& plan) const;
  optional_idx UnreadSide(LogicalOperator& op) const;
  void RemoveSide(std::unique_ptr<LogicalOperator>& op_ref, idx_t side);
  void WritePushdownExtractColumns(
    ReferencedColumn& col,
    absl::FunctionRef<ProjectionIndex(
      const ColumnIndex& new_index, optional_ptr<const LogicalType> cast_type)>
      callback);
  irs::containers::NodeHashMap<TableIndex, MaterializedCTEInfo>& GetCTEMap();
  optional_ptr<irs::containers::NodeHashMap<TableIndex, MaterializedCTEInfo>>
  TryGetCTEMap() const {
    return root.root_cte_map.get();
  }
};

class CTERefPruner : public LogicalOperatorVisitor {
 public:
  CTERefPruner(const TableIndex table_index,
               const irs::containers::FlatHashSet<ProjectionIndex>& columns);
  explicit CTERefPruner(
    const irs::containers::FlatHashMap<
      TableIndex, irs::containers::FlatHashSet<ProjectionIndex>>& columns)
    : referenced_columns(columns) {}

  void VisitOperator(LogicalOperator& op) override;

 private:
  irs::containers::FlatHashMap<TableIndex,
                               irs::containers::FlatHashSet<ProjectionIndex>>
    own_referenced_columns;
  const irs::containers::FlatHashMap<
    TableIndex, irs::containers::FlatHashSet<ProjectionIndex>>&
    referenced_columns;
  column_binding_map_t<std::vector<ColumnBinding>> projection_map_replacements;

 public:
  std::vector<ReplacementBinding> binding_replacements;
};

}  // namespace duckdb
