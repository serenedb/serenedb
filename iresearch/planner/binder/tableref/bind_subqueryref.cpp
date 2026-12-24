#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/planner/binder.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

Identifier Binder::UnnamedSubqueryAlias(idx_t index) {
	return index > 1 ? Identifier(absl::StrCat("unnamed_subquery", index)) : Identifier("unnamed_subquery");
}

BoundStatement Binder::Bind(SubqueryRef &ref) {
	auto binder = Binder::CreateBinder(context, this);
	binder->SetInsideSubquery();
	auto subquery = binder->BindNode(*ref.subquery->node);
	binder->alias = ref.alias.empty() ? "unnamed_subquery" : ref.alias;
	auto bind_index = subquery.plan->GetRootIndex();
	const auto subquery_alias = ref.alias.empty() ? UnnamedSubqueryAlias(unnamed_subquery_index++) : ref.alias;
	binder->is_outside_flattened = is_outside_flattened;
	bind_context.AddSubquery(bind_index, subquery_alias, ref, subquery);
	MoveCorrelatedExpressions(*binder);

	return subquery;
}

} // namespace duckdb
