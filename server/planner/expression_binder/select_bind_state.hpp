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

#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression_map.hpp"
#include "server/parser/group_by_node.hpp"
#include "server/parser/info/sample_options.hpp"
#include "server/planner/bound_query_node.hpp"
#include "server/planner/bound_statement.hpp"
#include "server/planner/operator/operator.hpp"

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
  SubexpressionMap<ParsedExpression, ProjectionIndex> group_map;
  NameIndex group_alias_map;
  irs::containers::FlatHashMap<ProjectionIndex, ProjectionIndex>
    collated_groups;
  irs::containers::FlatHashSet<idx_t> used_group_aliases;
  std::vector<ColumnSource> sources;

 public:
  idx_t PlaceOf(idx_t position) const;
  idx_t ItemAt(Binder& binder, idx_t position) const;
  void NoteItem(Binder& binder, idx_t item) const;
  bool HasAlias(const Binder& binder, const ColumnRefExpression& written) const;
  NameMatch FindAlias(Binder& binder,
                      const ColumnRefExpression& written) const {
    return TakeItem(binder, written, AliasOf(binder, written));
  }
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
  void SetExpressionHasSubquery(idx_t index) {
    subquery_expressions.insert(index);
  }

  bool AliasHasSubquery(idx_t index) const {
    return subquery_expressions.find(index) != subquery_expressions.end();
  }

  void AddExpandedColumn(idx_t expand_count);
  void AddRegularColumn() { AddExpandedColumn(1); }
  ProjectionIndex GetFinalIndex(idx_t index) const;

 private:
  NameMatch AliasOf(const Binder& binder,
                    const ColumnRefExpression& written) const;
  NameMatch TakeItem(Binder& binder, const ColumnRefExpression& written,
                     NameMatch match) const;

  //! The set of referenced aliases
  irs::containers::FlatHashSet<idx_t> referenced_aliases;
  //! The set of expressions that is volatile
  irs::containers::FlatHashSet<idx_t> volatile_expressions;
  //! The set of expressions that contains a subquery
  irs::containers::FlatHashSet<idx_t> subquery_expressions;
  //! Column indices after expansion of Expanded expressions (e.g.
  //! UNNEST(STRUCT) clauses)
  std::vector<ProjectionIndex> expanded_column_indices;
};

}  // namespace duckdb
