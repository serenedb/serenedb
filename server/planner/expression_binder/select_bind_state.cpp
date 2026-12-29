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

#include "server/planner/expression_binder/select_bind_state.hpp"

#include <limits>
#include <span>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/table_binding.hpp"

namespace duckdb {

idx_t SelectBindState::PlaceOf(idx_t position) const {
  if (sources.empty()) {
    return position;
  }
  for (idx_t i = 0; i < sources.size(); i++) {
    if (!sources[i].key.StartsWith(kHiddenColumn) && position-- == 0) {
      return i;
    }
  }
  return static_cast<idx_t>(std::numeric_limits<int64_t>::max());
}

idx_t SelectBindState::ItemAt(Binder& binder, idx_t position) const {
  binder.NotePositions(sources, position + 1);
  return PlaceOf(position);
}

void SelectBindState::NoteItem(Binder& binder, idx_t item) const {
  if (item < sources.size()) {
    binder.NotePositions(std::span{sources}.subspan(item, 1), 1);
  }
}

NameMatch SelectBindState::TakeItem(Binder& binder,
                                    const ColumnRefExpression& written,
                                    NameMatch match) const {
  if (match.is_ambiguous) {
    ThrowAmbiguousName(written.GetColumnName(), written.GetQueryLocation());
  }
  if (!match || match.position == DConstants::INVALID_INDEX) {
    return {};
  }
  NoteItem(binder, match.position);
  if (auto recorder = binder.GetRecorder(); recorder && written.node != 0) {
    recorder->Name(written.node, 0, Identifier{match.name});
  }
  return match;
}

NameMatch SelectBindState::AliasOf(const Binder& binder,
                                   const ColumnRefExpression& written) const {
  const auto& name = written.GetColumnName();
  const auto match = alias_map.Find(name);
  if (!match && !match.is_ambiguous) {
    return {};
  }
  const bool is_exact = match.name == name;
  return binder.KnowsFurtherOut(written) ||
             (!is_exact && binder.bind_context.Knows(written))
           ? NameMatch{}
           : match;
}

bool SelectBindState::HasAlias(const Binder& binder,
                               const ColumnRefExpression& written) const {
  const auto match = AliasOf(binder, written);
  return match || match.is_ambiguous;
}

NameMatch SelectBindState::FindAlias(Binder& binder,
                                     const ColumnRefExpression& written) const {
  return TakeItem(binder, written, AliasOf(binder, written));
}

NameMatch SelectBindState::FindOutputExactly(
  Binder& binder, const ColumnRefExpression& written) const {
  const auto& name = written.GetColumnName();
  const auto alias = TakeItem(binder, written, alias_map.FindExactly(name));
  return alias ? alias : TakeItem(binder, written, name_map.FindExactly(name));
}

NameMatch SelectBindState::FindOutput(
  Binder& binder, const ColumnRefExpression& written) const {
  if (const auto output = FindOutputExactly(binder, written)) {
    return output;
  }
  const auto& name = written.GetColumnName();
  const auto alias = TakeItem(binder, written, alias_map.Find(name));
  const auto output =
    alias ? alias : TakeItem(binder, written, name_map.Find(name));
  if (output && binder.KnowsFurtherOut(written)) {
    ThrowTwoMeanings(name, output.name, written.GetQueryLocation());
  }
  return output;
}

std::unique_ptr<ParsedExpression> SelectBindState::BindAlias(idx_t index) {
  ReferenceAlias(index);
  return original_expressions[index]->Copy();
}

void SelectBindState::ReferenceAlias(idx_t index) {
  if (volatile_expressions.find(index) != volatile_expressions.end()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Alias ",
                            SQLQuotedIdentifier::ToString(
                              original_expressions[index]->GetAlias()),
                            " referenced - but the expression has side "
                            "effects. This is not yet supported."));
  }
  referenced_aliases.insert(index);
}

void SelectBindState::SetExpressionIsVolatile(idx_t index) {
  // check if this expression has been referenced before
  if (referenced_aliases.find(index) != referenced_aliases.end()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Alias ",
                            SQLQuotedIdentifier::ToString(
                              original_expressions[index]->GetAlias()),
                            " referenced - but the expression has side "
                            "effects. This is not yet supported."));
  }
  volatile_expressions.insert(index);
}

void SelectBindState::SetExpressionHasSubquery(idx_t index) {
  subquery_expressions.insert(index);
}

bool SelectBindState::AliasHasSubquery(idx_t index) const {
  return subquery_expressions.find(index) != subquery_expressions.end();
}

void SelectBindState::AddExpandedColumn(idx_t expand_count) {
  if (expanded_column_indices.empty()) {
    expanded_column_indices.emplace_back(0);
  }
  expanded_column_indices.push_back(
    ProjectionIndex(expanded_column_indices.back() + expand_count));
}

void SelectBindState::AddRegularColumn() { AddExpandedColumn(1); }

ProjectionIndex SelectBindState::GetFinalIndex(idx_t index) const {
  if (index >= expanded_column_indices.size()) {
    return ProjectionIndex(index);
  }
  return expanded_column_indices[index];
}

}  // namespace duckdb
