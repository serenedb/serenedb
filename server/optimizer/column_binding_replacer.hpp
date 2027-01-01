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

#include "server/planner/column_binding_map.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

struct CorrelatedColumns;

class BoundColumnRefExpression;
class BoundSubqueryExpression;
class ColumnBindingReplacer;

struct ReplacementBinding {
 public:
  ReplacementBinding(ColumnBinding old_binding, ColumnBinding new_binding)
    : old_binding(old_binding), new_binding(new_binding), replace_type(false) {}
  ReplacementBinding(ColumnBinding old_binding, ColumnBinding new_binding,
                     LogicalType new_type)
    : old_binding(old_binding),
      new_binding(new_binding),
      replace_type(true),
      new_type(std::move(new_type)) {}

 public:
  ColumnBinding old_binding;
  ColumnBinding new_binding;

  bool replace_type;
  LogicalType new_type;
};

//! A validated graph of direct binding replacement edges.
//! Resolution follows these edges transitively and is independent of insertion
//! order.
class BindingReplacementGraph {
 public:
  ColumnBinding Resolve(ColumnBinding binding) const {
    return ResolveReplacement(binding).new_binding;
  }
  optional_ptr<const ReplacementBinding> Find(ColumnBinding old_binding) const;
  bool TryAdd(const ReplacementBinding& replacement);
  void Add(ColumnBinding old_binding, ColumnBinding new_binding) {
    Add(ReplacementBinding(old_binding, new_binding));
  }
  void Add(const ReplacementBinding& replacement);
  void Merge(const BindingReplacementGraph& replacements);
  void AddTo(ColumnBindingReplacer& replacer) const;
  BindingReplacementGraph ScopedToBoundary(
    const std::vector<ColumnBinding>& boundary) const;

  bool Empty() const { return replacement_bindings.empty(); }
  std::vector<ReplacementBinding>::const_iterator begin() const {
    return replacement_bindings.begin();
  }
  std::vector<ReplacementBinding>::const_iterator end() const {
    return replacement_bindings.end();
  }

 private:
  ReplacementBinding ResolveReplacement(ColumnBinding binding) const;
  std::vector<ReplacementBinding> replacement_bindings;
  column_binding_map_t<idx_t> replacement_positions;
};

//! The ColumnBindingReplacer updates column bindings (e.g., after changing the
//! operator plan), utility for optimizers
class ColumnBindingReplacer : public LogicalOperatorVisitor {
 public:
  ColumnBindingReplacer() {}

 public:
  //! Update each operator of the plan
  void VisitOperator(LogicalOperator& op) override;
  //! Update bindings owned by this operator without visiting its children
  virtual void VisitOperatorBindings(LogicalOperator& op);
  void VisitExpression(std::unique_ptr<Expression>* expression) override;
  //! Add binding replacements by position
  void AddReplacements(const std::vector<ColumnBinding>& old_bindings,
                       const std::vector<ColumnBinding>& new_bindings);

 protected:
  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override;

  class IndexScope {
   public:
    explicit IndexScope(ColumnBindingReplacer& replacer);
    ~IndexScope();

   private:
    ColumnBindingReplacer& replacer;
  };

  template<typename F>
  void ApplyReplacements(ColumnBinding binding, F&& apply);

 public:
  //! Do not recurse further than this operator (optional)
  optional_ptr<LogicalOperator> stop_operator;

  //! Contains all bindings that need to be updated
  std::vector<ReplacementBinding> replacement_bindings;

 private:
  void BuildReplacementIndex();

  idx_t index_depth = 0;
  idx_t scope_lookups = 0;
  bool index_built = false;
  column_binding_map_t<idx_t> first_replacement;
  std::vector<idx_t> next_replacement;
};

//! Like ColumnBindingReplacer, but also updates correlated-column metadata and
//! nested subquery plans.
class CorrelatedColumnBindingReplacer : public ColumnBindingReplacer {
 public:
  void VisitOperatorBindings(LogicalOperator& op) override;

 protected:
  void ReplaceCorrelatedColumns(CorrelatedColumns& columns);
  using ColumnBindingReplacer::VisitReplace;
  std::unique_ptr<Expression> VisitReplace(
    BoundSubqueryExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override;
};

//! Applies binding replacements together with their projection-layout
//! invariants.
class ColumnBindingRewrite {
 public:
  //! Rewrite a child, preserving the parent's explicit and implicit projection
  //! selections and updating its bindings. The callback may replace or wrap the
  //! child and must record its binding replacements in the supplied graph.
  //! Callers must still rewrite affected ancestors and resolve operator types
  //! after the complete transformation.
  static void RewriteChild(
    std::unique_ptr<LogicalOperator>& op, idx_t child_index,
    absl::FunctionRef<void(std::unique_ptr<LogicalOperator>&,
                           BindingReplacementGraph&)>
      rewrite);
  //! Apply the output-boundary view of a complete replacement graph to one
  //! parent-child edge.
  static void ApplyToChild(std::unique_ptr<LogicalOperator>& op,
                           idx_t child_index,
                           std::vector<ColumnBinding> old_child_bindings,
                           const BindingReplacementGraph& replacements);
  static std::vector<ColumnBinding> CaptureChildBindings(LogicalOperator& op,
                                                         idx_t child_index);
  static void ApplyToOperatorBindings(
    LogicalOperator& op, const BindingReplacementGraph& replacements);
  //! Verify that every previous public output binding is still reachable at the
  //! rewritten output boundary.
  static void ValidateOutput(const std::vector<ColumnBinding>& old_output,
                             const std::vector<ColumnBinding>& new_output,
                             const BindingReplacementGraph& replacements);

 private:
  static void RemapProjectionMapStrict(
    std::vector<ProjectionIndex>& projection_map,
    const std::vector<ColumnBinding>& original_child_bindings,
    const std::vector<ColumnBinding>& child_bindings_before,
    const std::vector<ColumnBinding>& child_bindings_after);
};

//! Replaces bindings in the ancestors of a replaced subtree, which the caller
//! visits bottom-up
class AncestorBindingReplacer {
 public:
  explicit AncestorBindingReplacer(ColumnBindingReplacer& replacer);

  //! Update the bindings owned by the ancestor and return whether its output
  //! still carries a new binding
  bool Replace(LogicalOperator& ancestor);
  //! Verify that no operator outside the replaced subtree still references a
  //! replaced binding
  void Verify(LogicalOperator& root, LogicalOperator& replaced_subtree) const;

 private:
  ColumnBindingReplacer& replacer;
  column_binding_set_t new_bindings;
};

}  // namespace duckdb
