#include "iresearch/common/bind_helpers.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/type_manager.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/main/config.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_join.h>

namespace duckdb {

Value ConvertVectorToValue(std::vector<Value> set) {
	if (set.empty()) {
		return Value::LIST(LogicalType::BOOLEAN, std::move(set));
	}
	return Value::LIST(std::move(set));
}

void ParseColumnsParameter(ClientContext &context, const Value &value, const std::string &function,
                           std::vector<Identifier> &names, std::vector<LogicalType> &types) {
	auto &type = value.type();
	if (type.id() != LogicalTypeId::STRUCT) {
		throw BinderException("%s \"columns\" requires a struct of column names and type names", function);
	}
	auto &children = StructValue::GetChildren(value);
	for (idx_t i = 0; i < children.size(); i++) {
		auto &name = StructType::GetChildName(type, i);
		auto &child = children[i];
		if (child.IsNull() || child.type().id() != LogicalTypeId::VARCHAR) {
			throw BinderException("%s requires a type specification as string for column \"%s\"", function,
			                      name.GetIdentifierName());
		}
		names.emplace_back(name);
		types.push_back(TypeManager::ParseLogicalType(StringValue::Get(child), context));
	}
	if (names.empty()) {
		throw BinderException("%s \"columns\" needs at least one column", function);
	}
}

std::vector<idx_t> ParseColumnsOrdered(const std::vector<Value> &set, const std::vector<Identifier> &names,
                                  const Identifier &option_name) {
	std::vector<idx_t> result;

	if (set.empty()) {
		throw BinderException("%s expects a column list or * as parameter", option_name);
	}

	// Maps option to bool indicating if its found and the index in the original set
	identifier_map_t<std::pair<bool, idx_t>> option_map;
	for (idx_t i = 0; i < set.size(); i++) {
		const auto [it, inserted] = option_map.emplace(std::make_pair(set[i].ToString(), std::make_pair(false, i)));
		if (!inserted) {
			throw BinderException("%s does now allow duplicate columns (found: %s)", option_name, set[i].ToString());
		}
	}
	result.resize(option_map.size());

	for (idx_t i = 0; i < names.size(); i++) {
		auto entry = option_map.find(names[i]);
		if (entry != option_map.end() && !entry->second.first) {
			result[entry->second.second] = i;
			entry->second.first = true;
		}
	}
	for (auto &entry : option_map) {
		if (!entry.second.first) {
			throw BinderException("%s expected to find %s, but it was not found in the table", option_name,
			                      entry.first.c_str());
		}
	}
	return result;
}

std::vector<idx_t> ParseColumnsOrdered(const Value &value, const std::vector<Identifier> &names, const Identifier &option_name) {
	std::vector<idx_t> result;

	// Only accept a list of arguments
	if (value.type().id() != LogicalTypeId::LIST) {
		// Support a single argument if it's '*'
		if (value.type().id() == LogicalTypeId::VARCHAR && value.GetValue<std::string>() == "*") {
			result.resize(names.size(), 0);
			absl::c_iota(result, 0);
			return result;
		}
		throw BinderException("%s expects a column list or * as parameter", option_name);
	}
	auto &children = ListValue::GetChildren(value);
	// accept '*' as single argument
	if (children.size() == 1 && children[0].type().id() == LogicalTypeId::VARCHAR &&
	    children[0].GetValue<std::string>() == "*") {
		result.resize(names.size(), 0);
		absl::c_iota(result, 0);
		return result;
	}
	return ParseColumnsOrdered(children, names, option_name);
}

std::vector<BoundOrderByNode> BindOrderByNodes(Binder &binder, TableIndex table_index, const Identifier &alias,
                                          const std::vector<Identifier> &names, const std::vector<LogicalType> &types,
                                          std::vector<OrderByNode> &orders) {
	auto child_binder = Binder::CreateBinder(binder.context, &binder);
	child_binder->bind_context.AddGenericBinding(table_index, alias, names, types);
	ExpressionBinder expr_binder(*child_binder, binder.context);
	std::vector<BoundOrderByNode> bound_orders;
	for (auto &order : orders) {
		bound_orders.emplace_back(order.type, order.null_order, expr_binder.Bind(order.expression));
	}
	return bound_orders;
}

std::vector<BoundOrderByNode> ParseOrderByColumns(Binder &binder, const std::vector<Value> &set,
                                             const BoundStatement &bound_statement, const Identifier &option_name) {
	// Parse
	const auto order_by_clause = absl::StrJoin(set, ", ", ToStringFormatter());
	auto parsed_orders = Parser(binder.context).ParseOrderList(order_by_clause);

	// Bind
	auto &config = DBConfig::GetConfig(binder.context);
	for (auto &parsed_order : parsed_orders) {
		parsed_order.type = config.ResolveOrder(binder.context, parsed_order.type);
		parsed_order.null_order = config.ResolveNullOrder(binder.context, parsed_order.type, parsed_order.null_order);
	}
	auto bound_orders = BindOrderByNodes(binder, binder.GenerateTableIndex(), "__copy_input", bound_statement.names,
	                                     bound_statement.types, parsed_orders);

	// Convert BoundColumnRefExpression to BoundReferenceExpression
	std::vector<Value> name_set;
	case_insensitive_map_t<std::pair<idx_t, std::vector<std::reference_wrapper<std::unique_ptr<Expression>>>>> name_map;
	for (auto &bound_order : bound_orders) {
		ExpressionIterator::VisitExpressionClassMutable(
		    bound_order.expression, ExpressionClass::BOUND_COLUMN_REF, [&](std::unique_ptr<Expression> &child) {
			    auto [it, inserted] = name_map.emplace(std::make_pair(
			        child->ToString(), std::make_pair(name_set.size(), std::vector<std::reference_wrapper<std::unique_ptr<Expression>>>())));
			    it->second.second.push_back(child);
			    if (inserted) {
				    // Ensure we only add unique values
				    name_set.emplace_back(child->ToString());
			    }
		    });
	}
	const auto indices = ParseColumnsOrdered(name_set, bound_statement.names, option_name);
	D_ASSERT(name_set.size() == indices.size());
	for (const auto &name_value : name_set) {
		auto name = name_value.ToString();
		const auto &[idx, expressions] = name_map[name];
		for (auto &expr : expressions) {
			expr.get() =
			    std::make_unique<BoundReferenceExpression>(Identifier(name), expr.get()->GetReturnType(), indices[idx]);
		}
	}

	return bound_orders;
}

} // namespace duckdb
