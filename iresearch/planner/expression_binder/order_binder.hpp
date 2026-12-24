//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression_binder/order_binder.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/parser/expression_map.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"

namespace duckdb {
class Binder;
class ColumnRefExpression;
class Expression;
class SelectNode;
struct SelectBindState;

//! The ORDER binder is responsible for binding an expression within the ORDER BY clause of a SQL statement
class OrderBinder {
public:
	OrderBinder(std::vector<std::reference_wrapper<Binder>> binders, SelectBindState &bind_state);
	OrderBinder(std::vector<std::reference_wrapper<Binder>> binders, SelectNode &node, SelectBindState &bind_state);

public:
	std::unique_ptr<Expression> Bind(std::unique_ptr<ParsedExpression> expr);

	bool HasExtraList() const {
		return extra_list;
	}
	const std::vector<std::reference_wrapper<Binder>> &GetBinders() const {
		return binders;
	}

	std::unique_ptr<Expression> CreateExtraReference(std::unique_ptr<ParsedExpression> expr);

	//! Sets the query component, for error messages
	void SetQueryComponent(std::string component = std::string());

private:
	std::unique_ptr<Expression> CreateProjectionReference(ParsedExpression &expr, const idx_t index);
	std::unique_ptr<Expression> BindConstant(ParsedExpression &expr);
	optional_idx FindSelectedColumn(const ColumnRefExpression &colref, NameCase rule) const;
	bool NamesInputColumn(const ColumnRefExpression &colref) const;
	optional_idx TryGetProjectionReference(ParsedExpression &expr) const;

private:
	std::vector<std::reference_wrapper<Binder>> binders;
	optional_ptr<std::vector<std::unique_ptr<ParsedExpression>>> extra_list;
	SelectBindState &bind_state;
	std::string query_component = "ORDER BY";
};

} // namespace duckdb
