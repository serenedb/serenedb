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

#include "iresearch/common/name_lookup.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression_map.hpp"
#include "iresearch/parser/group_by_node.hpp"
#include "iresearch/parser/parsed_data/sample_options.hpp"
#include "iresearch/planner/bound_query_node.hpp"
#include "iresearch/planner/bound_statement.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

//! Bind state during a SelectNode
struct SelectBindState {
  // Mapping of (alias -> index) and a mapping of (Expression -> index) for the
  // SELECT list
  NameIndex alias_map;
  NameIndex name_map;
  parsed_expression_map_t<idx_t> projection_map;
  //! The original unparsed expressions. This is exported after binding, because
  //! the binding might change the expressions (e.g. when a * clause is present)
  std::vector<std::unique_ptr<ParsedExpression>> original_expressions;
  std::vector<std::unique_ptr<ParsedExpression>> unbound_groups;
  parsed_expression_map_t<ProjectionIndex> group_map;
  NameIndex group_alias_map;
  irs::containers::NodeHashMap<ProjectionIndex, ProjectionIndex>
    collated_groups;
  irs::containers::NodeHashSet<idx_t> used_group_aliases;
  std::vector<ColumnSource> sources;

 public:
  idx_t PlaceOf(idx_t position) const;
  idx_t ItemAt(Binder& binder, idx_t position) const;
  void NoteItem(Binder& binder, idx_t item) const;
  bool HasAlias(const Binder& binder, const ColumnRefExpression& written) const;
  NameMatch FindAlias(Binder& binder, const ColumnRefExpression& written) const;
  NameMatch FindOutputExactly(Binder& binder,
                              const ColumnRefExpression& written) const;
  NameMatch FindOutput(Binder& binder,
                       const ColumnRefExpression& written) const;
  std::unique_ptr<ParsedExpression> BindAlias(idx_t index);
  void ReferenceAlias(idx_t index);
  bool IsExpandedColumn(idx_t index) const {
    return index + 1 < expanded_column_indices.size() &&
           expanded_column_indices[index + 1].GetIndex() -
               expanded_column_indices[index].GetIndex() !=
             1;
  }

  void SetExpressionIsVolatile(idx_t index);
  void SetExpressionHasSubquery(idx_t index);

  bool AliasHasSubquery(idx_t index) const;

  void AddExpandedColumn(idx_t expand_count);
  void AddRegularColumn();
  ProjectionIndex GetFinalIndex(idx_t index) const;

  void AddWindowKeyTarget(const ParsedExpression& expr);
  void MatchWindowKey(Binder& binder, ParsedExpression& key);

 private:
  struct KnownCall {
    QualifiedName name;
    uint32_t arguments;
    sdb::catalog::Kind builtin;
    bool can_be_volatile;
  };

  bool CanBeVolatile(Binder& binder, const FunctionExpression& call);
  bool CanBeVolatile(Binder& binder, const ParsedExpression& expr);

  NameMatch AliasOf(const Binder& binder,
                    const ColumnRefExpression& written) const;
  NameMatch TakeItem(Binder& binder, const ColumnRefExpression& written,
                     NameMatch match) const;

  //! The set of referenced aliases
  irs::containers::NodeHashSet<idx_t> referenced_aliases;
  //! The set of expressions that is volatile
  irs::containers::NodeHashSet<idx_t> volatile_expressions;
  //! The set of expressions that contains a subquery
  irs::containers::NodeHashSet<idx_t> subquery_expressions;
  //! Column indices after expansion of Expanded expressions (e.g.
  //! UNNEST(STRUCT) clauses)
  std::vector<ProjectionIndex> expanded_column_indices;
  std::vector<std::unique_ptr<ParsedExpression>> window_key_targets;
  std::vector<KnownCall> known_calls;
};

}  // namespace duckdb
