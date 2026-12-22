#include "server/planner/binder.hpp"
#include "server/parser/tableref/column_data.hpp"
#include "server/planner/operator/column_data_get.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

BoundStatement Binder::Bind(ColumnDataRef &ref) {
	auto &collection = *ref.collection;
	auto types = collection.Types();

	BoundStatement result;
	result.names = std::move(ref.expected_names);
	result.names.reserve(types.size());
	for (idx_t i = result.names.size(); i < types.size(); i++) {
		result.names.emplace_back(absl::StrCat("column", i + 1));
	}
	result.types = types;
	auto bind_index = GenerateTableIndex();
	bind_context.AddGenericBinding(bind_index, ref.alias, result.names, types);

	result.plan =
	    std::make_unique<LogicalColumnDataGet>(bind_index, std::move(types), std::move(ref.collection));
	return result;
}

} // namespace duckdb
