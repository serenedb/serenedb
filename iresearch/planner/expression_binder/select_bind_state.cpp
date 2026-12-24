#include "iresearch/planner/expression_binder/select_bind_state.hpp"
#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/planner/binder.hpp"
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

optional_idx SelectBindState::FindAlias(Binder &binder, const Identifier &name) const {
	const auto entry = alias_map.find(name);
	if (entry == alias_map.end()) {
		return optional_idx();
	}
	NoteItem(binder, entry->second);
	return entry->second;
}

optional_idx SelectBindState::FindOutput(Binder &binder, const Identifier &name) const {
	if (const auto alias = FindAlias(binder, name); alias.IsValid()) {
		return alias;
	}
	const auto entry = name_map.find(name);
	if (entry == name_map.end() || entry->second == DConstants::INVALID_INDEX) {
		return optional_idx();
	}
	NoteItem(binder, entry->second);
	return entry->second;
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
