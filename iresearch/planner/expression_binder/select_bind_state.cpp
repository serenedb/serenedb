#include "iresearch/planner/expression_binder/select_bind_state.hpp"
#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/definition_recorder.hpp"
#include "iresearch/planner/table_binding.hpp"

#include <span>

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
	return static_cast<idx_t>(NumericLimits<int64_t>::Maximum());
}

idx_t SelectBindState::ItemAt(Binder &binder, idx_t position) const {
	binder.NotePositions(sources, position + 1);
	return PlaceOf(position);
}

void SelectBindState::NoteItem(Binder &binder, idx_t item) const {
	if (item < sources.size()) {
		binder.NotePositions(std::span {sources}.subspan(item, 1), 1);
	}
}

NameMatch SelectBindState::FindItem(Binder& binder, const NameIndex& names,
                                    const ColumnRefExpression& written,
                                    NameCase name_case) const {
  const auto part = written.ColumnNames().size() - 1;
  const auto& name = written.ColumnNames()[part];
  const auto match = names.Find(name, name_case);
  if (match.is_ambiguous) {
    ThrowAmbiguousName(name, written.GetQueryLocation());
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

bool SelectBindState::HasAlias(const ColumnRefExpression& written) const {
  const auto part = written.ColumnNames().size() - 1;
  const auto match =
    alias_map.Find(written.ColumnNames()[part], written.CaseOfPart(part));
  return match || match.is_ambiguous;
}

NameMatch SelectBindState::FindAlias(
  Binder& binder, const ColumnRefExpression& written) const {
  return FindItem(binder, alias_map, written,
                  written.CaseOfPart(written.ColumnNames().size() - 1));
}

NameMatch SelectBindState::FindOutput(Binder& binder,
                                      const ColumnRefExpression& written,
                                      NameCase name_case) const {
  const auto alias = FindItem(binder, alias_map, written, name_case);
  return alias ? alias : FindItem(binder, name_map, written, name_case);
}

std::unique_ptr<ParsedExpression> SelectBindState::BindAlias(idx_t index) {
	ReferenceAlias(index);
	return original_expressions[index]->Copy();
}

void SelectBindState::ReferenceAlias(idx_t index) {
	if (volatile_expressions.find(index) != volatile_expressions.end()) {
		throw BinderException("Alias %s referenced - but the expression has side "
		                      "effects. This is not yet supported.",
		                      original_expressions[index]->GetAlias());
	}
	referenced_aliases.insert(index);
}

void SelectBindState::SetExpressionIsVolatile(idx_t index) {
	// check if this expression has been referenced before
	if (referenced_aliases.find(index) != referenced_aliases.end()) {
		throw BinderException("Alias %s referenced - but the expression has side "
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
	expanded_column_indices.push_back(ProjectionIndex(expanded_column_indices.back() + expand_count));
}

void SelectBindState::AddRegularColumn() {
	AddExpandedColumn(1);
}

ProjectionIndex SelectBindState::GetFinalIndex(idx_t index) const {
	if (index >= expanded_column_indices.size()) {
		return ProjectionIndex(index);
	}
	return expanded_column_indices[index];
}

} // namespace duckdb
