#include "iresearch/parser/parsed_expression_iterator.hpp"

#include "iresearch/common/stack_depth.hpp"
#include "iresearch/parser/expression/list.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/parser/tableref.hpp"

namespace duckdb {

void ParsedExpressionIterator::EnumerateChildren(const ParsedExpression &expression,
                                                 const std::function<void(const ParsedExpression &child)> &callback) {
	StackDepth::Check();
	for (const auto &child : expression.Children()) {
		callback(child);
	}
}

void ParsedExpressionIterator::EnumerateChildren(ParsedExpression &expr,
                                                 const std::function<void(ParsedExpression &child)> &callback) {
	EnumerateChildren(expr, [&](std::unique_ptr<ParsedExpression> &child) {
		D_ASSERT(child);
		callback(*child);
	});
}

void ParsedExpressionIterator::EnumerateChildren(
    ParsedExpression &expr, const std::function<void(std::unique_ptr<ParsedExpression> &child)> &callback) {
	StackDepth::Check();
	for (auto &child : expr.ChildrenMutable()) {
		callback(child);
	}
}

void ParsedExpressionIterator::EnumerateQueryNodeModifiers(
    QueryNode &node, const std::function<void(std::unique_ptr<ParsedExpression> &child)> &callback) {
	for (auto &modifier : node.modifiers) {
		EnumerateChildren(*modifier, {callback, [](TableRef &) {}, [](QueryNode &) {}});
	}
}

void ParsedExpressionIterator::EnumerateTableRefChildren(
    TableRef &ref, const std::function<void(std::unique_ptr<ParsedExpression> &child)> &expr_callback,
    const std::function<void(TableRef &ref)> &ref_callback) {
	StackDepth::Check();
	EnumerateChildren(
	    ref, {expr_callback, [&](TableRef &child) { EnumerateTableRefChildren(child, expr_callback, ref_callback); },
	          [&](QueryNode &child) { EnumerateQueryNodeChildren(child, expr_callback, ref_callback); }});
	ref_callback(ref);
}

void ParsedExpressionIterator::EnumerateQueryNodeChildren(
    QueryNode &node, const std::function<void(std::unique_ptr<ParsedExpression> &child)> &expr_callback,
    const std::function<void(TableRef &ref)> &ref_callback) {
	StackDepth::Check();
	EnumerateChildren(
	    node, {expr_callback, [&](TableRef &child) { EnumerateTableRefChildren(child, expr_callback, ref_callback); },
	           [&](QueryNode &child) { EnumerateQueryNodeChildren(child, expr_callback, ref_callback); }});
}

void ParsedExpressionIterator::VisitExpressionClass(
    const ParsedExpression &expr, ExpressionClass expr_class,
    const std::function<void(const ParsedExpression &child)> &callback) {
	if (expr.GetExpressionClass() == expr_class) {
		callback(expr);
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { VisitExpressionClass(child, expr_class, callback); });
}

void ParsedExpressionIterator::VisitExpressionClassMutable(
    ParsedExpression &expr, ExpressionClass expr_class, const std::function<void(ParsedExpression &child)> &callback) {
	if (expr.GetExpressionClass() == expr_class) {
		callback(expr);
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](ParsedExpression &child) { VisitExpressionClassMutable(child, expr_class, callback); });
}

} // namespace duckdb
