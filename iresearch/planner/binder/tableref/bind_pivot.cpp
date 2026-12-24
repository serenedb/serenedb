#include "iresearch/planner/binder.hpp"
#include "iresearch/parser/tableref/pivotref.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/expression/case_expression.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"
#include "iresearch/parser/expression/conjunction_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/positional_reference_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/common/types/value_map.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/planner/binder/statement/ddl.hpp"
#include "iresearch/planner/binder/statement/label_command.hpp"
#include "iresearch/planner/tableref/bound_pivotref.hpp"
#include "iresearch/planner/definition_recorder.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/routine.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/function/type_constructor.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/query_result.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_pivot.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/planner/expression_binder/constant_binder.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

static void ConstructPivots(PivotRef &ref, std::vector<PivotValueElement> &pivot_values, idx_t pivot_idx = 0,
                            const PivotValueElement &current_value = PivotValueElement()) {
	auto &pivot = ref.pivots[pivot_idx];
	bool last_pivot = pivot_idx + 1 == ref.pivots.size();
	for (auto &entry : pivot.entries) {
		PivotValueElement new_value = current_value;
		std::string name = entry.alias.GetIdentifierName();
		D_ASSERT(entry.values.size() == pivot.pivot_expressions.size());
		for (idx_t v = 0; v < entry.values.size(); v++) {
			auto &value = entry.values[v];
			new_value.values.push_back(value);
			if (entry.alias.empty()) {
				if (name.empty()) {
					name = value.ToString();
				} else {
					absl::StrAppend(&name, "_", value.ToString());
				}
			}
		}
		if (!current_value.name.empty()) {
			new_value.name = absl::StrCat(current_value.name, "_", name);
		} else {
			new_value.name = std::move(name);
		}
		if (new_value.name.empty()) {
			new_value.name = "''";
		}
		if (last_pivot) {
			pivot_values.push_back(std::move(new_value));
		} else {
			// need to recurse
			ConstructPivots(ref, pivot_values, pivot_idx + 1, new_value);
		}
	}
}

static void ExtractPivotExpressions(ParsedExpression &root_expr, identifier_set_t &handled_columns,
                                    optional_ptr<DummyBinding> macro_binding) {
	ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(
	    root_expr, [&](const ColumnRefExpression &child_colref) {
		    if (child_colref.IsQualified()) {
			    if (child_colref.ColumnNames()[0].StartsWith(DummyBinding::DUMMY_NAME) && macro_binding &&
			        macro_binding->HasMatchingBinding(Identifier(child_colref.GetName()))) {
				    throw ParameterNotResolvedException();
			    }
			    throw BinderException(child_colref, "PIVOT expression cannot contain qualified columns");
		    }
		    handled_columns.insert(child_colref.GetColumnName());
	    });
}

template <typename Visit>
static void VisitPivotAggregates(Binder &binder, std::unique_ptr<ParsedExpression> &expr, const Visit &visit) {
	if (expr->GetExpressionType() == ExpressionType::FUNCTION) {
		auto &function = expr->Cast<FunctionExpression>();
		const auto found = binder.FindFunctions(function);
		if (!found) {
			binder.GetLookup().GetFunctions(
			    {.name = function.GetQualifiedName(), .location = function.GetQueryLocation()},
			    WrittenArguments {function.GetArguments()});
		}
		if (found.function && found.function->header.kind == sdb::catalog::Kind::Aggregate) {
			visit(expr);
			return;
		}
	}
	if (expr->GetExpressionType() == ExpressionType::COLUMN_REF) {
		throw BinderException(*expr, "Columns can only be referenced within the aggregate of a PIVOT expression");
	}
	ParsedExpressionIterator::EnumerateChildren(
	    *expr, [&](std::unique_ptr<ParsedExpression> &child) { VisitPivotAggregates(binder, child, visit); });
}

static void ExtractPivotAggregateExpression(Binder &binder, std::unique_ptr<ParsedExpression> &expr,
                                            std::vector<std::reference_wrapper<FunctionExpression>> &aggregates) {
	VisitPivotAggregates(binder, expr, [&](std::unique_ptr<ParsedExpression> &aggregate) {
		aggregates.push_back(aggregate->Cast<FunctionExpression>());
	});
}

static void ReplacePivotAggregateExpression(Binder &binder, std::unique_ptr<ParsedExpression> &expr,
                                            std::unique_ptr<ParsedExpression> &replacement_expr) {
	VisitPivotAggregates(binder, expr, [&](std::unique_ptr<ParsedExpression> &aggregate) {
		if (replacement_expr->GetExpressionType() != ExpressionType::COLUMN_REF) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Pivot expression can only have one aggregate"),
			                CURSOR_POS(aggregate->GetQueryLocation().CursorPosition()));
		}
		std::swap(aggregate, replacement_expr);
	});
}

static std::unique_ptr<SelectNode> ConstructInitialGrouping(PivotRef &ref, std::vector<std::unique_ptr<ParsedExpression>> all_columns,
                                                       const identifier_set_t &handled_columns) {
	auto subquery = std::make_unique<SelectNode>();
	subquery->from_table = std::move(ref.source);
	if (ref.groups.empty()) {
		// if rows are not specified any columns that are not pivoted/aggregated on are added to the GROUP BY clause
		for (auto &entry : all_columns) {
			auto column_entry = Binder::GetResolvedColumnExpression(*entry);
			if (!column_entry) {
				throw InternalException("Unexpected child of pivot source - not a ColumnRef");
			}
			auto &columnref = column_entry->Cast<ColumnRefExpression>();
			if (handled_columns.find(columnref.GetColumnName()) == handled_columns.end()) {
				// not handled - add to grouping set
				subquery->groups.group_expressions.push_back(
				    ConstantExpression::Integer(NumericCast<int64_t>(subquery->select_list.size() + 1)));
				subquery->select_list.push_back(std::make_unique<ColumnRefExpression>(columnref.GetColumnName()));
			}
		}
	} else {
		// if rows are specified only the columns mentioned in rows are added as groups
		for (auto &row : ref.groups) {
			subquery->groups.group_expressions.push_back(
			    ConstantExpression::Integer(NumericCast<int64_t>(subquery->select_list.size() + 1)));
			subquery->select_list.push_back(std::make_unique<ColumnRefExpression>(row));
		}
	}
	return subquery;
}

static std::unique_ptr<SelectNode> PivotFilteredAggregate(Binder &binder, PivotRef &ref,
                                                     std::vector<std::unique_ptr<ParsedExpression>> all_columns,
                                                     const identifier_set_t &handled_columns,
                                                     std::vector<PivotValueElement> pivot_values) {
	auto subquery = ConstructInitialGrouping(ref, std::move(all_columns), handled_columns);

	// push the filtered aggregates
	for (auto &pivot_value : pivot_values) {
		std::unique_ptr<ParsedExpression> filter;
		idx_t pivot_value_idx = 0;
		for (auto &pivot_column : ref.pivots) {
			for (auto &pivot_expr : pivot_column.pivot_expressions) {
				auto column_ref = std::make_unique<CastExpression>(LogicalType::VARCHAR, pivot_expr->Copy());
				auto constant_value = ConstantExpression::FromValue(
				    pivot_value.values[pivot_value_idx++].DefaultCastAs(LogicalType::VARCHAR));
				auto comp_expr = std::make_unique<ComparisonExpression>(ExpressionType::COMPARE_NOT_DISTINCT_FROM,
				                                                 std::move(column_ref), std::move(constant_value));
				filter = ConjunctionExpression::Conjoin(std::move(filter), std::move(comp_expr));
			}
		}
		for (auto &aggregate : ref.aggregates) {
			auto copied_aggr = aggregate->Copy();

			std::vector<std::reference_wrapper<FunctionExpression>> aggregates;
			ExtractPivotAggregateExpression(binder, copied_aggr, aggregates);
			D_ASSERT(aggregates.size() == 1);

			auto &aggregate_filter = aggregates[0].get().FilterMutable();
			aggregate_filter = ConjunctionExpression::Conjoin(
			    std::move(aggregate_filter), aggregate == ref.aggregates.back() ? std::move(filter) : filter->Copy());
			auto &aggr_name = aggregate->GetAlias();
			// if there are multiple aggregates specified we add the name of the aggregate as well
			auto name = ref.aggregates.size() > 1 || !aggr_name.empty()
			                ? absl::StrCat(pivot_value.name, "_",
			                               aggr_name.empty() ? aggregate->GetName().GetIdentifierName()
			                                                 : aggr_name.GetIdentifierName())
			                : pivot_value.name;
			copied_aggr->SetAlias(Identifier(std::move(name)));
			subquery->select_list.push_back(std::move(copied_aggr));
		}
	}
	return subquery;
}

struct PivotBindState {
	std::vector<Identifier> internal_group_names;
	std::vector<Identifier> group_names;
	std::vector<Identifier> aggregate_names;
	std::vector<Identifier> internal_aggregate_names;
};

static std::unique_ptr<SelectNode> PivotInitialAggregate(Binder &binder, PivotBindState &bind_state,
                                                    PivotRef &ref, std::vector<std::unique_ptr<ParsedExpression>> all_columns,
                                                    const identifier_set_t &handled_columns) {
	auto subquery_stage1 = ConstructInitialGrouping(ref, std::move(all_columns), handled_columns);

	idx_t group_count = 0;
	for (auto &expr : subquery_stage1->select_list) {
		bind_state.group_names.push_back(expr->GetName());
		if (expr->GetAlias().empty()) {
			expr->SetAlias(Identifier(absl::StrCat("__internal_pivot_group", ++group_count)));
		}
		bind_state.internal_group_names.emplace_back(expr->GetAlias());
	}
	// group by all of the pivot values
	idx_t pivot_count = 0;
	for (auto &pivot_column : ref.pivots) {
		for (auto &pivot_expr : pivot_column.pivot_expressions) {
			if (pivot_expr->GetAlias().empty()) {
				pivot_expr->SetAlias(Identifier(absl::StrCat("__internal_pivot_ref", ++pivot_count)));
			}
			auto pivot_alias = pivot_expr->GetAlias();
			subquery_stage1->groups.group_expressions.push_back(
			    ConstantExpression::Integer(NumericCast<int64_t>(subquery_stage1->select_list.size() + 1)));
			subquery_stage1->select_list.push_back(std::move(pivot_expr));
			pivot_expr = std::make_unique<ColumnRefExpression>(pivot_alias);
		}
	}
	idx_t aggregate_count = 0;
	// finally add the aggregates
	for (auto &aggregate : ref.aggregates) {
		auto aggregate_alias = absl::StrCat("__internal_pivot_aggregate", ++aggregate_count);
		auto aggr_name = aggregate->GetAlias();
		if (aggr_name.empty() && ref.aggregates.size() > 1) {
			aggr_name = Identifier(aggregate->ToString());
		}
		if (!aggr_name.empty()) {
			aggr_name = Identifier(absl::StrCat("_", aggr_name.GetIdentifierName()));
		}

		std::unique_ptr<ParsedExpression> aggregate_ref;
		aggregate_ref = std::make_unique<ColumnRefExpression>(Identifier(aggregate_alias));
		ReplacePivotAggregateExpression(binder, aggregate, aggregate_ref);

		bind_state.aggregate_names.emplace_back(std::move(aggr_name));
		bind_state.internal_aggregate_names.push_back(Identifier(aggregate_alias));
		aggregate_ref->SetAlias(Identifier(std::move(aggregate_alias)));
		subquery_stage1->select_list.push_back(std::move(aggregate_ref));
	}
	return subquery_stage1;
}

std::unique_ptr<ParsedExpression> ConstructPivotExpression(std::unique_ptr<ParsedExpression> pivot_expr) {
	std::vector<std::unique_ptr<ParsedExpression>> backslash_args;
	backslash_args.push_back(std::make_unique<CastExpression>(LogicalType::VARCHAR, std::move(pivot_expr)));
	backslash_args.push_back(ConstantExpression::String("\\"));
	backslash_args.push_back(ConstantExpression::String("\\\\"));
	std::vector<std::unique_ptr<ParsedExpression>> separator_args;
	separator_args.push_back(FunctionExpression::Builtin("replace", std::move(backslash_args)));
	separator_args.push_back(ConstantExpression::String("_"));
	separator_args.push_back(ConstantExpression::String("\\_"));
	std::vector<std::unique_ptr<ParsedExpression>> key_args;
	key_args.push_back(ConstantExpression::String("v"));
	key_args.push_back(FunctionExpression::Builtin("replace", std::move(separator_args)));
	std::vector<std::unique_ptr<ParsedExpression>> coalesce_children;
	coalesce_children.push_back(FunctionExpression::Builtin("||", std::move(key_args)));
	coalesce_children.push_back(ConstantExpression::String("N"));
	auto coalesce = std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_COALESCE, std::move(coalesce_children));
	return std::move(coalesce);
}

static std::unique_ptr<SelectNode> PivotListAggregate(PivotBindState &bind_state, PivotRef &ref,
                                                 std::unique_ptr<SelectNode> subquery_stage1) {
	auto subquery_stage2 = std::make_unique<SelectNode>();
	// wrap the subquery of stage 1
	auto subquery_select = std::make_unique<SelectStatement>();
	subquery_select->node = std::move(subquery_stage1);
	auto subquery_ref = std::make_unique<SubqueryRef>(std::move(subquery_select));

	// add all of the groups
	for (idx_t gr = 0; gr < bind_state.internal_group_names.size(); gr++) {
		subquery_stage2->groups.group_expressions.push_back(
		    ConstantExpression::Integer(NumericCast<int64_t>(subquery_stage2->select_list.size() + 1)));
		auto group_reference = std::make_unique<ColumnRefExpression>(bind_state.internal_group_names[gr]);
		group_reference->SetAlias(bind_state.internal_group_names[gr]);
		subquery_stage2->select_list.push_back(std::move(group_reference));
	}

	// construct the list aggregates
	for (idx_t aggr = 0; aggr < bind_state.internal_aggregate_names.size(); aggr++) {
		auto colref = std::make_unique<ColumnRefExpression>(bind_state.internal_aggregate_names[aggr]);
		std::vector<std::unique_ptr<ParsedExpression>> list_children;
		list_children.push_back(std::move(colref));
		auto aggregate =
		    FunctionExpression::Builtin("list", std::move(list_children), sdb::catalog::Kind::Aggregate);
		aggregate->SetAlias(bind_state.internal_aggregate_names[aggr]);
		subquery_stage2->select_list.push_back(std::move(aggregate));
	}
	// construct the pivot list
	auto pivot_name = "__internal_pivot_name";
	std::unique_ptr<ParsedExpression> expr;
	for (auto &pivot : ref.pivots) {
		for (auto &pivot_expr : pivot.pivot_expressions) {
			auto coalesce = ConstructPivotExpression(std::move(pivot_expr));
			if (!expr) {
				expr = std::move(coalesce);
			} else {
				// string concat
				std::vector<std::unique_ptr<ParsedExpression>> concat_children;
				concat_children.push_back(std::move(expr));
				concat_children.push_back(ConstantExpression::String("_"));
				concat_children.push_back(std::move(coalesce));
				expr = FunctionExpression::Builtin("concat", std::move(concat_children));
			}
		}
	}
	// list(coalesce)
	std::vector<std::unique_ptr<ParsedExpression>> list_children;
	list_children.push_back(std::move(expr));
	auto aggregate = FunctionExpression::Builtin("list", std::move(list_children), sdb::catalog::Kind::Aggregate);

	aggregate->SetAlias(Identifier(pivot_name));
	subquery_stage2->select_list.push_back(std::move(aggregate));

	subquery_stage2->from_table = std::move(subquery_ref);
	return subquery_stage2;
}

void ReplacePivotColumnRef(ParsedExpression &root_expr, const Identifier &name) {
	ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(
	    root_expr, [&](ColumnRefExpression &colref) { colref.ColumnNamesMutable()[0] = name; });
}

namespace {

std::vector<Identifier> PivotColumnNames(const PivotRef &ref) {
	std::vector<Identifier> names;
	names.reserve(ref.bound_group_names.size() + ref.bound_pivot_values.size() * ref.bound_aggregate_names.size());
	names.insert(names.end(), ref.bound_group_names.begin(), ref.bound_group_names.end());
	for (const auto &pivot_value : ref.bound_pivot_values) {
		for (const auto &aggr_name : ref.bound_aggregate_names) {
			names.emplace_back(absl::StrCat(pivot_value.name, aggr_name.GetIdentifierName()));
		}
	}
	QueryResult::DeduplicateColumns(names);
	return names;
}

}

static std::unique_ptr<SelectNode> PivotFinalOperator(PivotBindState &bind_state, PivotRef &ref,
                                                 std::unique_ptr<SelectNode> subquery,
                                                 std::vector<PivotValueElement> pivot_values) {
	auto final_pivot_operator = std::make_unique<SelectNode>();
	// wrap the subquery of stage 1
	auto subquery_select = std::make_unique<SelectStatement>();
	subquery_select->node = std::move(subquery);
	auto subquery_ref = std::make_unique<SubqueryRef>(std::move(subquery_select));

	auto bound_pivot = std::make_unique<PivotRef>();
	bound_pivot->bound_pivot_values = std::move(pivot_values);
	bound_pivot->bound_group_names = std::move(bind_state.group_names);
	bound_pivot->bound_aggregate_names = std::move(bind_state.aggregate_names);
	bound_pivot->source = std::move(subquery_ref);

	for (auto &group_name : bound_pivot->bound_group_names) {
		final_pivot_operator->select_list.push_back(std::make_unique<ColumnRefExpression>(group_name));
	}
	auto names = PivotColumnNames(*bound_pivot);
	idx_t aggr_name_idx = bound_pivot->bound_group_names.size();
	for (idx_t pivot_idx = 0; pivot_idx < bound_pivot->bound_pivot_values.size(); pivot_idx++) {
		for (idx_t aggr_idx = 0; aggr_idx < ref.aggregates.size(); aggr_idx++) {
			auto aggr = ref.aggregates[aggr_idx]->Copy();
			auto &pivot_aggr_name = names[aggr_name_idx++];
			// replace column ref with name
			ReplacePivotColumnRef(*aggr, pivot_aggr_name);
			aggr->SetAlias(pivot_aggr_name);

			final_pivot_operator->select_list.push_back(std::move(aggr));
		}
	}

	final_pivot_operator->from_table = std::move(bound_pivot);
	return final_pivot_operator;
}

void ExtractPivotAggregates(BoundStatement &node, std::vector<std::unique_ptr<Expression>> &aggregates) {
	std::reference_wrapper<LogicalOperator> op(*node.plan);
	bool found_first_aggregate = false;
	while (true) {
		if (op.get().type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
			if (found_first_aggregate) {
				break;
			}
			found_first_aggregate = true;
		}
		if (op.get().children.size() != 1) {
			throw InternalException("Pivot - expected an aggregate");
		}
		op = *op.get().children[0];
	}
	auto &aggr_op = op.get().Cast<LogicalAggregate>();
	for (auto &aggr : aggr_op.expressions) {
		if (aggr->GetAlias() == "__collated_group") {
			continue;
		}
		aggregates.push_back(aggr->Copy());
	}
}

BoundStatement Binder::BindBoundPivot(PivotRef &ref) {
	// bind the child table in a child binder
	BoundPivotRef result;
	result.bind_index = GenerateTableIndex();
	result.child_binder = Binder::CreateBinder(context, this);
	result.child = result.child_binder->Bind(*ref.source);
	if (!result.child_binder->correlated_columns.empty()) {
		throw BinderException("PIVOT is not supported in correlated subqueries yet");
	}

	auto &aggregates = result.bound_pivot.aggregates;
	ExtractPivotAggregates(result.child, aggregates);

	if (aggregates.size() < ref.bound_aggregate_names.size()) {
		std::vector<std::string> unique_names;
		identifier_set_t seen;
		for (auto &name : ref.bound_aggregate_names) {
			if (seen.find(name) == seen.end()) {
				unique_names.push_back(name.GetIdentifierName());
				seen.insert(name);
			}
		}

		if (unique_names.size() != aggregates.size()) {
			throw InternalException("Pivot aggregate mismatch: %llu unique names, %llu aggregates", unique_names.size(),
			                        aggregates.size());
		}

		identifier_map_t<idx_t> name_to_position;
		for (idx_t i = 0; i < unique_names.size(); i++) {
			name_to_position[Identifier(unique_names[i])] = i;
		}

		std::vector<std::unique_ptr<Expression>> expanded_aggs;
		for (auto &expected_name : ref.bound_aggregate_names) {
			idx_t position = name_to_position[expected_name];
			expanded_aggs.push_back(aggregates[position]->Copy());
		}

		result.bound_pivot.aggregates = std::move(expanded_aggs);
	}

	if (aggregates.size() != ref.bound_aggregate_names.size()) {
		throw InternalException("Pivot aggregate count mismatch (expected %llu, found %llu)",
		                        ref.bound_aggregate_names.size(), aggregates.size());
	}

	std::vector<Identifier> child_names;
	std::vector<LogicalType> child_types;
	result.child_binder->bind_context.GetTypesAndNames(child_names, child_types);

	auto names = PivotColumnNames(ref);
	std::vector<LogicalType> types;
	types.reserve(names.size());
	// emit the groups
	for (idx_t i = 0; i < ref.bound_group_names.size(); i++) {
		types.push_back(child_types[i]);
	}
	// emit the pivot columns
	for (auto &pivot_value : ref.bound_pivot_values) {
		auto key = absl::StrJoin(pivot_value.values, "_", [](std::string *out, const Value &value) {
			if (value.IsNull()) {
				out->push_back('N');
			} else {
				out->push_back('v');
				for (const auto c : value.ToString()) {
					if (c == '\\' || c == '_') {
						out->push_back('\\');
					}
					out->push_back(c);
				}
			}
		});
		for (auto &aggr : aggregates) {
			result.bound_pivot.pivot_values.push_back(key);
			types.push_back(aggr->GetReturnType());
		}
	}
	result.bound_pivot.group_count = ref.bound_group_names.size();
	result.bound_pivot.types = types;
	Identifier subquery_alias = ref.alias.empty() ? Identifier("__unnamed_pivot") : ref.alias;
	bind_context.AddGenericBinding(result.bind_index, subquery_alias, names, types);

	MoveCorrelatedExpressions(*result.child_binder);

	BoundStatement result_statement;
	result_statement.plan =
	    std::make_unique<LogicalPivot>(result.bind_index, std::move(result.child.plan), std::move(result.bound_pivot));
	return result_statement;
}

static void BindPivotConstantInList(std::unique_ptr<ParsedExpression> &expr, std::vector<Value> &values, Binder &binder) {
	Value val;
	ConstantBinder const_binder(binder, binder.context, "PIVOT IN list");
	auto bound_expr = const_binder.Bind(expr);
	if (!bound_expr->IsFoldable()) {
		throw BinderException(expr->GetQueryLocation(), "PIVOT IN list must contain constant expressions");
	}
	auto folded_value = ExpressionExecutor::EvaluateScalar(binder.context, *bound_expr);
	values.push_back(folded_value);
}

static bool TryExtractUnpivotList(ParsedExpression &expr, std::vector<Identifier> &column_names) {
	auto initial_size = column_names.size();
	switch (expr.GetExpressionType()) {
	case ExpressionType::COLUMN_REF: {
		auto &colref = expr.Cast<ColumnRefExpression>();
		if (colref.IsQualified()) {
			return false;
		}
		column_names.push_back(colref.GetColumnName());
		return true;
	}
	case ExpressionType::VALUE_CONSTANT: {
		auto &constant = expr.Cast<ConstantExpression>();
		column_names.push_back(Identifier(constant.GetLiteral().ToValue().ToString()));
		return true;
	}
	case ExpressionType::FUNCTION: {
		auto &function = expr.Cast<FunctionExpression>();
		if (function.FunctionName() != "row" || function.GetArgumentsMutable().empty()) {
			return false;
		}
		for (auto &child : function.GetArgumentsMutable()) {
			if (!TryExtractUnpivotList(*child.GetExpressionMutable(), column_names)) {
				column_names.resize(initial_size);
				return false;
			}
		}
		return true;
	}
	default:
		return false;
	}
}

static void BindPivotInList(std::unique_ptr<ParsedExpression> &expr, std::vector<Value> &values, Binder &binder) {
	switch (expr->GetExpressionType()) {
	case ExpressionType::COLUMN_REF: {
		auto &colref = expr->Cast<ColumnRefExpression>();
		if (colref.IsQualified()) {
			throw BinderException(expr->GetQueryLocation(), "PIVOT IN list cannot contain qualified column references");
		}
		values.emplace_back(colref.GetColumnName());
	} break;
	case ExpressionType::FUNCTION: {
		auto &function = expr->Cast<FunctionExpression>();
		if (function.FunctionName() == "row") {
			for (auto &child : function.GetArgumentsMutable()) {
				BindPivotInList(child.GetExpressionMutable(), values, binder);
			}
		} else {
			BindPivotConstantInList(expr, values, binder);
		}
	} break;
	default: {
		BindPivotConstantInList(expr, values, binder);
	} break;
	}
}

std::vector<PivotColumnEntry> Binder::ValuesOfEnum(const PivotRef &ref, idx_t pivot) {
	const auto &name = ref.pivots[pivot].pivot_enum;
	const auto type = TypeOf(GetObject(sdb::catalog::NameSet::Types, name, {}, ref.query_location));
	if (type.id() != LogicalTypeId::ENUM) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
		                ERR_MSG("Pivot must reference an ENUM type: \"", name, "\" is of type \"", type.ToString(), "\""),
		                CURSOR_POS(ref.query_location.CursorPosition()));
	}
	if (!type.IsComplete()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE), ERR_MSG("ENUM type is incomplete"),
		                CURSOR_POS(ref.query_location.CursorPosition()));
	}
	const auto list = [&] {
		std::vector<PivotColumnEntry> entries;
		const auto count = EnumType::GetSize(type);
		entries.reserve(count);
		for (idx_t i = 0; i < count; ++i) {
			auto &entry = entries.emplace_back();
			entry.alias = Identifier {EnumType::GetString(type, i).AsView()};
			entry.values.emplace_back(entry.alias.GetIdentifierName());
		}
		return entries;
	};
	if (auto recorder = GetRecorder(); recorder && ref.node != 0) {
		recorder->EnumValues(ref.node, pivot, list());
	}
	return list();
}

namespace {

class PivotLabels final : public LabelCommand {
public:
	explicit PivotLabels(std::vector<PivotColumnEntry> &entries) : _entries {entries} {
	}

	std::string_view Name() const noexcept final {
		return "PIVOT";
	}

	void Run(ClientContext &, GlobalSinkState *taken) const final {
		const auto labels = LabelsOf(*taken);
		_entries.reserve(labels.size());
		for (const auto label : labels) {
			_entries.emplace_back().values.emplace_back(label);
		}
	}

private:
	std::vector<PivotColumnEntry> &_entries;
};

} // namespace

void Binder::AddValuesInData(PivotColumn &pivot) {
	SetAlwaysRequireRebind();
	const auto child_binder = CreateBinder(context, this);
	auto values = child_binder->BindNode(*pivot.subquery);
	if (!child_binder->correlated_columns.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("PIVOT is not supported in correlated subqueries yet"));
	}
	if (values.types.size() != 1) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("subquery has too many columns"));
	}
	auto labels = CastLogicalOperatorToTypes(values.types, {LogicalType::VARCHAR}, std::move(values.plan));
	context.RunBound(*child_binder, PlanCommand(std::make_unique<PivotLabels>(pivot.entries), std::move(labels)));
}

void Binder::NoteNames(std::span<const Identifier> names) {
	for (const auto &name : names) {
		for (const auto &binding : bind_context.GetMatchingBindings(name)) {
			NoteRead(binding, binding.get().GetBindingIndex(name));
		}
	}
}

std::unique_ptr<SelectNode> Binder::BindPivot(PivotRef &ref, std::vector<std::unique_ptr<ParsedExpression>> all_columns) {
	// keep track of the columns by which we pivot/aggregate
	// any columns which are not pivoted/aggregated on are added to the GROUP BY clause
	identifier_set_t handled_columns;

	std::vector<std::reference_wrapper<FunctionExpression>> pivot_aggregates;
	// parse the aggregate, and extract the referenced columns from the aggregate
	for (auto &aggr : ref.aggregates) {
		if (aggr->HasSubquery()) {
			throw BinderException(*aggr, "Pivot expression cannot contain subqueries");
		}
		if (aggr->IsWindow()) {
			throw BinderException(*aggr, "Pivot expression cannot contain window functions");
		}
		idx_t aggregate_count = pivot_aggregates.size();
		ExtractPivotAggregateExpression(*this, aggr, pivot_aggregates);
		if (pivot_aggregates.size() != aggregate_count + 1) {
			if (pivot_aggregates.size() == aggregate_count) {
				throw BinderException(
				    *aggr, "Pivot expression must contain exactly one aggregate, but no aggregates were found");
			}
			throw BinderException(*aggr, "Pivot expression must contain exactly one aggregate, but %d were found",
			                      pivot_aggregates.size() - aggregate_count);
		}
	}
	for (auto &aggr : pivot_aggregates) {
		ExtractPivotExpressions(aggr.get(), handled_columns, macro_binding);
	}

	// process the in-lists
	for (auto &pivot_column : ref.pivots) {
		D_ASSERT(pivot_column.unpivot_names.empty());

		for (auto &pivot_entry : pivot_column.entries) {
			// bind the expressions in the IN list
			if (!pivot_entry.values.empty()) {
				continue;
			}
			if (!pivot_entry.expr) {
				throw BinderException("PIVOT IN list - expected an expression or value");
			}

			BindPivotInList(pivot_entry.expr, pivot_entry.values, *this);

			// check that we have the expected number of values
			const auto expected_size = pivot_column.pivot_expressions.size();
			const auto values_size = pivot_entry.values.size();

			if (values_size != expected_size) {
				throw BinderException("PIVOT IN list - inconsistent amount of rows - expected %d but got %d",
				                      expected_size, values_size);
			}

			// clear the expression after binding, we only need the values from now
			pivot_entry.expr = nullptr;
		}
	}

	// first add all pivots to the set of handled columns, and check for duplicates
	idx_t total_pivots = 1;
	for (idx_t pivot_idx = 0; pivot_idx < ref.pivots.size(); pivot_idx++) {
		auto &pivot = ref.pivots[pivot_idx];
		if (!pivot.pivot_enum.empty()) {
			pivot.entries = ValuesOfEnum(ref, pivot_idx);
		} else if (pivot.subquery) {
			AddValuesInData(pivot);
		}
		total_pivots *= pivot.entries.size();
		// add the pivoted column to the columns that have been handled
		for (auto &pivot_name : pivot.pivot_expressions) {
			ExtractPivotExpressions(*pivot_name, handled_columns, macro_binding);
		}
		value_set_t pivots;
		for (auto &entry : pivot.entries) {
			D_ASSERT(!entry.expr);
			Value val;
			if (entry.values.size() == 1) {
				val = entry.values[0];
			} else {
				val = Value::LIST(LogicalType::VARCHAR, entry.values);
			}
			if (pivots.find(val) != pivots.end()) {
				throw BinderException(ref, "The value \"%s\" was specified multiple times in the IN clause",
				                      val.ToString());
			}
			if (entry.values.size() != pivot.pivot_expressions.size()) {
				throw BinderException(ref, "PIVOT IN list - inconsistent amount of rows - expected %d but got %d",
				                      pivot.pivot_expressions.size(), entry.values.size());
			}
			pivots.insert(val);
		}
	}
	auto pivot_limit = Settings::Get<PivotLimitSetting>(context);
	if (total_pivots >= pivot_limit) {
		throw BinderException(ref, "Pivot column limit of %llu exceeded. Use SET pivot_limit=X to increase the limit.",
		                      pivot_limit);
	}

	// construct the required pivot values recursively
	std::vector<PivotValueElement> pivot_values;
	ConstructPivots(ref, pivot_values);

	std::unique_ptr<SelectNode> pivot_node;
	// pivots have three components
	// - the pivots (i.e. future column names)
	// - the groups (i.e. the future row names
	// - the aggregates (i.e. the values of the pivot columns)

	// we have two ways of executing a pivot statement
	// (1) the straightforward manner of filtered aggregates SUM(..) FILTER (pivot_value=X)
	// (2) computing the aggregates once, then using LIST to group the aggregates together with the PIVOT operator
	// -> filtered aggregates are faster when there are FEW pivot values
	// -> LIST is faster when there are MANY pivot values
	// we switch dynamically based on the number of pivots to compute
	auto pivot_filter_threshold = Settings::Get<PivotFilterThresholdSetting>(context);
	if (pivot_values.size() <= pivot_filter_threshold) {
		// use a set of filtered aggregates
		pivot_node =
		    PivotFilteredAggregate(*this, ref, std::move(all_columns), handled_columns, std::move(pivot_values));
	} else {
		// executing a pivot statement happens in three stages
		// 1) execute the query "SELECT {groups}, {pivots}, {aggregates} FROM {from_clause} GROUP BY {groups}, {pivots}
		// this computes all values that are required in the final result, but not yet in the correct orientation
		// 2) execute the query "SELECT {groups}, LIST({pivots}), LIST({aggregates}) FROM [Q1] GROUP BY {groups}
		// this pushes all pivots and aggregates that belong to a specific group together in an aligned manner
		// 3) push a PIVOT operator, that performs the actual pivoting of the values into the different columns

		PivotBindState bind_state;
		// Pivot Stage 1
		// SELECT {groups}, {pivots}, {aggregates} FROM {from_clause} GROUP BY {groups}, {pivots}
		auto subquery_stage1 =
		    PivotInitialAggregate(*this, bind_state, ref, std::move(all_columns), handled_columns);

		// Pivot stage 2
		// SELECT {groups}, LIST({pivots}), LIST({aggregates}) FROM [Q1] GROUP BY {groups}
		auto subquery_stage2 = PivotListAggregate(bind_state, ref, std::move(subquery_stage1));

		// Pivot stage 3
		// construct the final pivot operator
		pivot_node = PivotFinalOperator(bind_state, ref, std::move(subquery_stage2), std::move(pivot_values));
	}
	return pivot_node;
}

struct UnpivotEntry {
	Identifier alias;
	std::vector<Identifier> column_names;
	std::vector<std::unique_ptr<ParsedExpression>> expressions;
};

void Binder::ExtractUnpivotEntries(Binder &child_binder, PivotColumnEntry &entry,
                                   std::vector<UnpivotEntry> &unpivot_entries) {
	// Try to bind the entry expression as values - but only when it is composed purely of column
	// references and constants (a column list). Entries that contain other expressions are
	// unpivoted as expressions instead of being folded into column names.
	if (entry.expr) {
		std::vector<Identifier> column_list;
		if (TryExtractUnpivotList(*entry.expr, column_list)) {
			try {
				auto expr_copy = entry.expr->Copy();
				BindPivotInList(expr_copy, entry.values, child_binder);
				// successfully bound as values - clear the expression
				entry.expr = nullptr;
			} catch (...) {
				// ignore binder exceptions here - we fall back to expression mode
				entry.values.clear();
			}
		}
	}

	if (!entry.expr) {
		// pivot entry without an expression - generate one
		UnpivotEntry unpivot_entry;
		unpivot_entry.alias = Identifier(entry.alias.GetIdentifierName());
		for (auto &val : entry.values) {
			auto column_name = val.ToString();
			if (column_name.empty()) {
				throw BinderException("UNPIVOT - empty column name not supported");
			}
			unpivot_entry.expressions.push_back(std::make_unique<ColumnRefExpression>(Identifier(column_name)));
		}
		unpivot_entries.push_back(std::move(unpivot_entry));
		return;
	}

	std::vector<Identifier> column_names;
	if (TryExtractUnpivotList(*entry.expr, column_names)) {
		UnpivotEntry unpivot_entry;
		unpivot_entry.alias = Identifier(entry.alias.GetIdentifierName());
		for (auto &column_name : column_names) {
			if (column_name.empty()) {
				throw BinderException("UNPIVOT - empty column name not supported");
			}
			unpivot_entry.expressions.push_back(std::make_unique<ColumnRefExpression>(column_name));
		}
		unpivot_entries.push_back(std::move(unpivot_entry));
		return;
	}

	D_ASSERT(entry.values.empty());
	// expand star expressions (if any)
	std::vector<std::unique_ptr<ParsedExpression>> star_columns;
	child_binder.ExpandStarExpression(std::move(entry.expr), star_columns);

	for (auto &expr : star_columns) {
		// create one pivot entry per result column
		UnpivotEntry unpivot_entry;
		if (!expr->GetAlias().empty()) {
			unpivot_entry.alias = Identifier(expr->GetAlias().GetIdentifierName());
		}
		unpivot_entry.expressions.push_back(std::move(expr));
		unpivot_entries.push_back(std::move(unpivot_entry));
	}
}

void Binder::ExtractUnpivotColumnName(ParsedExpression &expr, std::vector<Identifier> &result) {
	if (expr.GetExpressionType() == ExpressionType::COLUMN_REF) {
		auto &colref = expr.Cast<ColumnRefExpression>();
		result.push_back(colref.GetColumnName());
		return;
	}
	if (expr.GetExpressionType() == ExpressionType::SUBQUERY) {
		throw BinderException(expr, "UNPIVOT list cannot contain subqueries");
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](ParsedExpression &child) { ExtractUnpivotColumnName(child, result); });
}

std::unique_ptr<SelectNode> Binder::BindUnpivot(Binder &child_binder, PivotRef &ref,
                                           std::vector<std::unique_ptr<ParsedExpression>> all_columns) {
	D_ASSERT(ref.groups.empty());
	D_ASSERT(ref.pivots.size() == 1);

	auto select_node = std::make_unique<SelectNode>();
	select_node->from_table = std::move(ref.source);

	// handle the pivot
	auto &unpivot = ref.pivots[0];

	// handle star expressions in any entries
	std::vector<UnpivotEntry> unpivot_entries;
	for (auto &entry : unpivot.entries) {
		ExtractUnpivotEntries(child_binder, entry, unpivot_entries);
	}
	if (unpivot_entries.empty()) {
		throw BinderException(ref, "UNPIVOT clause must unpivot on at least one column - zero were provided");
	}

	identifier_set_t handled_columns;
	identifier_map_t<Identifier> name_map;
	for (auto &entry : unpivot_entries) {
		for (auto &unpivot_expr : entry.expressions) {
			std::vector<Identifier> result;
			ExtractUnpivotColumnName(*unpivot_expr, result);
			if (result.empty()) {
				throw BinderException(
				    *unpivot_expr,
				    "UNPIVOT clause must contain exactly one column - expression \"%s\" does not contain any",
				    unpivot_expr->ToString());
			}
			if (result.size() > 1) {
				throw BinderException(
				    *unpivot_expr,
				    "UNPIVOT clause must contain exactly one column - expression \"%s\" contains multiple (%s)",
				    unpivot_expr->ToString(), absl::StrJoin(result, ", ", IdentifierNameFormatter()));
			}
			child_binder.NoteNames(result);
			handled_columns.insert(result[0]);
			entry.column_names.push_back(std::move(result[0]));
		}
	}

	std::vector<Identifier> select_names;
	for (auto &col_expr : all_columns) {
		if (col_expr->GetExpressionType() != ExpressionType::COLUMN_REF) {
			throw InternalException("Unexpected child of pivot source - not a ColumnRef");
		}
		auto &columnref = col_expr->Cast<ColumnRefExpression>();
		auto &column_name = columnref.GetColumnName();
		auto entry = handled_columns.find(column_name);
		if (entry == handled_columns.end()) {
			// not handled - add to the set of regularly selected columns
			select_names.push_back(col_expr->GetName());
			select_node->select_list.push_back(std::move(col_expr));
		} else {
			name_map[column_name] = column_name;
			handled_columns.erase(entry);
		}
	}
	if (!handled_columns.empty()) {
		for (auto &entry : handled_columns) {
			throw BinderException(ref, "Column %s referenced in UNPIVOT but no matching entry was found in the table",
			                      entry);
		}
	}
	std::vector<Value> unpivot_names;
	for (auto &entry : unpivot_entries) {
		std::string generated_name;
		D_ASSERT(entry.expressions.size() == entry.column_names.size());
		for (idx_t c = 0; c < entry.expressions.size(); c++) {
			auto name_entry = name_map.find(entry.column_names[c]);
			if (name_entry == name_map.end()) {
				throw InternalException("Unpivot - could not find column name in name map");
			}
			absl::StrAppend(&generated_name, generated_name.empty() ? "" : "_", name_entry->second.GetIdentifierName());
		}
		unpivot_names.emplace_back(!entry.alias.empty() ? entry.alias : Identifier(std::move(generated_name)));
	}
	std::vector<std::vector<std::unique_ptr<ParsedExpression>>> unpivot_expressions;
	for (idx_t v_idx = 1; v_idx < unpivot_entries.size(); v_idx++) {
		if (unpivot_entries[v_idx].expressions.size() != unpivot_entries[0].expressions.size()) {
			throw BinderException(
			    ref,
			    "UNPIVOT value count mismatch - entry has %llu values, but expected all entries to have %llu values",
			    unpivot_entries[v_idx].expressions.size(), unpivot_entries[0].expressions.size());
		}
	}

	for (idx_t v_idx = 0; v_idx < unpivot_entries[0].expressions.size(); v_idx++) {
		std::vector<std::unique_ptr<ParsedExpression>> expressions;
		expressions.reserve(unpivot_entries.size());
		for (auto &entry : unpivot_entries) {
			expressions.push_back(std::move(entry.expressions[v_idx]));
		}
		unpivot_expressions.push_back(std::move(expressions));
	}

	idx_t column_count = select_names.size();
	idx_t unnest_count = unpivot_expressions.size();
	// add the names for the generated unpivot lists
	select_names.push_back("unpivot_names");
	for (idx_t i = 0; i < unpivot_expressions.size(); i++) {
		if (i > 0) {
			select_names.push_back(Identifier(absl::StrCat("unpivot_list_", i + 1)));
		} else {
			select_names.push_back(Identifier("unpivot_list"));
		}
	}

	// now de-duplicate the names
	QueryResult::DeduplicateColumns(select_names);

	// construct the UNNEST expression for the set of names (constant)
	auto unpivot_list = Value::LIST(LogicalType::VARCHAR, std::move(unpivot_names));
	auto unpivot_name_expr = ConstantExpression::FromValue(unpivot_list);
	unpivot_name_expr->SetAlias(select_names[column_count]);
	select_node->select_list.push_back(std::move(unpivot_name_expr));

	// construct the unpivot lists for the set of unpivoted columns
	if (ref.unpivot_names.size() != unpivot_expressions.size()) {
		throw BinderException(ref, "UNPIVOT name count mismatch - got %d names but %d expressions",
		                      ref.unpivot_names.size(), unpivot_expressions.size());
	}
	for (idx_t i = 0; i < unpivot_expressions.size(); i++) {
		auto list_expr = FunctionExpression::Builtin("unpivot_list", std::move(unpivot_expressions[i]));
		list_expr->SetAlias(select_names[column_count + 1 + i]);
		select_node->select_list.push_back(std::move(list_expr));
	}

	// move the unpivot lists into a subquery
	auto result_node = std::make_unique<SelectNode>();
	auto sub_select = std::make_unique<SelectStatement>();
	sub_select->node = std::move(select_node);
	auto subquery = std::make_unique<SubqueryRef>(std::move(sub_select));
	subquery->alias = "unpivot";

	result_node->from_table = std::move(subquery);

	// construct the final UNNEST calls which generate the final unpivot result
	for (idx_t i = 0; i < column_count; i++) {
		auto select_col = std::make_unique<PositionalReferenceExpression>(i + 1);
		result_node->select_list.push_back(std::move(select_col));
	}

	auto unpivot_name_list = std::make_unique<ColumnRefExpression>(std::move(select_names[column_count]));
	std::vector<std::unique_ptr<ParsedExpression>> unnest_name_children;
	unnest_name_children.push_back(std::move(unpivot_name_list));
	auto unnest_name_expr = std::make_unique<FunctionExpression>("unnest", std::move(unnest_name_children));
	unnest_name_expr->SetAlias(unpivot.unpivot_names[0]);
	result_node->select_list.push_back(std::move(unnest_name_expr));

	for (idx_t i = 0; i < unnest_count; i++) {
		auto unpivot_internal_name = std::move(select_names[column_count + 1 + i]);

		auto unpivot_list_ref = std::make_unique<ColumnRefExpression>(std::move(unpivot_internal_name));
		std::vector<std::unique_ptr<ParsedExpression>> unnest_val_children;
		unnest_val_children.push_back(std::move(unpivot_list_ref));
		auto unnest_val_expr = std::make_unique<FunctionExpression>("unnest", std::move(unnest_val_children));
		auto &unnest_name = i < ref.column_name_alias.size() ? ref.column_name_alias[i] : ref.unpivot_names[i];
		unnest_val_expr->SetAlias(unnest_name);
		result_node->select_list.push_back(std::move(unnest_val_expr));
	}
	if (ref.include_nulls) {
		return result_node;
	}

	const auto result_count = result_node->select_list.size();
	auto unnest_select = std::make_unique<SelectStatement>();
	unnest_select->node = std::move(result_node);
	auto unnest_subquery = std::make_unique<SubqueryRef>(std::move(unnest_select));
	unnest_subquery->alias = "unpivot_unnested";

	auto filter_node = std::make_unique<SelectNode>();
	filter_node->from_table = std::move(unnest_subquery);
	for (idx_t i = 1; i <= result_count; i++) {
		filter_node->select_list.push_back(std::make_unique<PositionalReferenceExpression>(i));
		if (i > column_count + 1) {
			auto filter = std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL,
			                                                   std::make_unique<PositionalReferenceExpression>(i));
			filter_node->where_clause =
			    ConjunctionExpression::Conjoin(std::move(filter_node->where_clause), std::move(filter));
		}
	}
	return filter_node;
}

BoundStatement Binder::Bind(PivotRef &ref) {
	if (!ref.source) {
		throw InternalException("Pivot without a source!?");
	}
	if (!ref.bound_pivot_values.empty() || !ref.bound_group_names.empty() || !ref.bound_aggregate_names.empty()) {
		// bound pivot
		return BindBoundPivot(ref);
	}

	// bind the source of the pivot
	// we need to do this to be able to expand star expressions
	if (ref.source->type == TableReferenceType::SUBQUERY && ref.source->alias.empty()) {
		ref.source->alias = Identifier(absl::StrCat("__internal_pivot_alias_", GenerateTableIndex().index));
	}
	auto copied_source = ref.source->Copy();
	auto star_binder = Binder::CreateBinder(context, this);
	star_binder->Bind(*copied_source);

	// figure out the set of column names that are in the source of the pivot
	std::vector<std::unique_ptr<ParsedExpression>> all_columns;
	for (auto &column : star_binder->bind_context.ColumnsOfStar(StarExpression())) {
		all_columns.push_back(std::move(column.expression));
	}
	for (const auto &binding : star_binder->bind_context.GetBindingsList()) {
		NoteStar(*binding);
	}
	star_binder->NoteNames(ref.groups);

	std::unique_ptr<SelectNode> select_node;
	if (!ref.aggregates.empty()) {
		select_node = BindPivot(ref, std::move(all_columns));
	} else {
		select_node = BindUnpivot(*star_binder, ref, std::move(all_columns));
	}
	auto child_binder = Binder::CreateBinder(context, this);
	auto result = child_binder->BindNode(*select_node);
	auto root_index = result.plan->GetRootIndex();

	MoveCorrelatedExpressions(*child_binder);
	Identifier subquery_alias = ref.alias.empty() ? Identifier("__unnamed_pivot") : ref.alias;
	bind_context.AddSubquery(root_index, subquery_alias, ref.column_name_alias, result);
	return result;
}

} // namespace duckdb
