#include "iresearch/planner/expression_binder/select_bind_state.hpp"

#include "iresearch/catalog/catalog_entry_retriever.hpp"
#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"

namespace duckdb {

optional_idx SelectBindState::FindAlias(const ColumnRefExpression &colref) {
	if (!ExpressionBinder::IsPotentialAlias(colref)) {
		return optional_idx();
	}
	auto entry = alias_map.find(colref.GetColumnName());
	if (entry == alias_map.end()) {
		return optional_idx();
	}
	RecordOutput(colref);
	return entry->second;
}

void SelectBindState::RecordOutput(const ColumnRefExpression &colref) {
	if (recorded_names && !colref.IsQualified()) {
		recorded_names->AddColumn(colref.GetQueryLocation(), {.output = true});
	}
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
