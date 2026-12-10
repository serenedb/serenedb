//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/column_binding_resolver.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/common/vector.hpp"

namespace duckdb {

//! The ColumnBindingResolver resolves ColumnBindings into base tables
//! (table_index, column_index) into physical indices into the DataChunks that
//! are used within the execution engine
class ColumnBindingResolver : public LogicalOperatorVisitor {
public:
	explicit ColumnBindingResolver(bool verify_only = false);
	DUCKDB_API ColumnBindingResolver(vector<ColumnBinding> bindings, vector<LogicalType> types);

	void VisitOperator(LogicalOperator &op) override;

protected:
	unique_ptr<Expression> VisitReplace(BoundColumnRefExpression &expr, unique_ptr<Expression> *expr_ptr) override;

	const vector<ColumnBinding> &Bindings() const {
		return bindings;
	}
	const vector<LogicalType> &Types() const {
		return types;
	}
	optional_idx FindBinding(ColumnBinding binding);

private:
	void SetBindings(vector<ColumnBinding> new_bindings, vector<LogicalType> new_types);

	vector<ColumnBinding> bindings;
	vector<LogicalType> types;
	bool verify_only;
	idx_t external_binding_updates = 0;
	bool binding_positions_valid = false;
	column_binding_map_t<idx_t> binding_positions;
};
} // namespace duckdb
