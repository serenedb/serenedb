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

#include "iresearch/planner/expression_binder/select_bind_state.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>

#include <limits>
#include <span>

#include "catalog/definition.hpp"
#include "catalog/kind.hpp"
#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/definition_recorder.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/routine.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/down_cast.hpp"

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
    throw BinderException(
      "Alias %s referenced - but the expression has side "
      "effects. This is not yet supported.",
      original_expressions[index]->GetAlias());
  }
  referenced_aliases.insert(index);
}

void SelectBindState::SetExpressionIsVolatile(idx_t index) {
  // check if this expression has been referenced before
  if (referenced_aliases.find(index) != referenced_aliases.end()) {
    throw BinderException(
      "Alias %s referenced - but the expression has side "
      "effects. This is not yet supported.",
      original_expressions[index]->GetAlias());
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

namespace {

using Calls = absl::InlinedVector<FunctionExpression*, 4>;

void FindCalls(ParsedExpression& expr, Calls& calls) {
  StackDepth::Check();
  if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
    calls.push_back(&downCast<FunctionExpression>(expr));
  }
  for (auto& child : expr.ChildrenMutable()) {
    FindCalls(*child, calls);
  }
}

}  // namespace

void SelectBindState::AddWindowKeyTarget(const ParsedExpression& expr) {
  window_key_targets.push_back(expr.Copy());
}

bool SelectBindState::CanBeVolatile(Binder& binder,
                                    const FunctionExpression& call) {
  const WrittenArguments written{call.GetArguments()};
  if (call.reference.oid != 0 || !written.names.empty()) {
    return true;
  }
  const auto& name = call.GetQualifiedName();
  const auto known = absl::c_find_if(known_calls, [&](const KnownCall& other) {
    return other.arguments == written.count &&
           other.builtin == call.reference.builtin && other.name == name;
  });
  if (known != known_calls.end()) {
    return known->can_be_volatile;
  }
  const auto found = binder.FindFunctions(call);
  const auto has_volatile = [&]<typename D>() {
    const auto* definition = found.function ? found.function->If<D>() : nullptr;
    return !definition ||
           absl::c_any_of(
             definition->functions.functions, [](const auto& overload) {
               return overload->GetStability() == FunctionStability::VOLATILE;
             });
  };
  const bool can_be_volatile =
    !found.routines.empty() ||
    (has_volatile.operator()<sdb::catalog::ScalarFunctionDefinition>() &&
     has_volatile.operator()<sdb::catalog::AggregateDefinition>());
  known_calls.push_back({
    .name = name,
    .arguments = written.count,
    .builtin = call.reference.builtin,
    .can_be_volatile = can_be_volatile,
  });
  return can_be_volatile;
}

bool SelectBindState::CanBeVolatile(Binder& binder,
                                    const ParsedExpression& expr) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::COLUMN_REF:
      return HasAlias(binder, downCast<ColumnRefExpression>(expr));
    case ExpressionClass::FUNCTION:
      if (CanBeVolatile(binder, downCast<FunctionExpression>(expr))) {
        return true;
      }
      break;
    case ExpressionClass::CONSTANT:
    case ExpressionClass::CASE:
    case ExpressionClass::CAST:
    case ExpressionClass::COMPARISON:
    case ExpressionClass::CONJUNCTION:
    case ExpressionClass::OPERATOR:
    case ExpressionClass::BETWEEN:
      break;
    default:
      return true;
  }
  StackDepth::Check();
  return absl::c_any_of(expr.Children(), [&](const auto& child) {
    return CanBeVolatile(binder, child);
  });
}

void SelectBindState::MatchWindowKey(Binder& binder, ParsedExpression& key) {
  // Only volatile aggregates need the place of the call they repeat.
  if (!CanBeVolatile(binder, key)) {
    return;
  }
  Calls calls;
  FindCalls(key, calls);
  if (calls.empty()) {
    return;
  }
  const auto matches = [&](const std::unique_ptr<ParsedExpression>& expr) {
    return expr && expr->Equals(key);
  };
  auto target = absl::c_find_if(original_expressions, matches);
  if (target == original_expressions.end()) {
    target = absl::c_find_if(window_key_targets, matches);
    if (target == window_key_targets.end()) {
      AddWindowKeyTarget(key);
      return;
    }
  }
  Calls sources;
  FindCalls(**target, sources);
  SDB_ASSERT(calls.size() == sources.size());
  for (size_t i = 0; i < calls.size(); ++i) {
    calls[i]->SetPlace(sources[i]->Place());
    calls[i]->SetQueryLocation(sources[i]->GetQueryLocation());
  }
}

}  // namespace duckdb
