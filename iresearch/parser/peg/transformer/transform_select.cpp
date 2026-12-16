#include "iresearch/common/enum_util.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/result_modifier.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/expression_map.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/peg/ast/distinct_clause.hpp"
#include "iresearch/parser/peg/ast/join_prefix.hpp"
#include "iresearch/parser/peg/ast/join_qualifier.hpp"
#include "iresearch/parser/peg/ast/limit_percent_result.hpp"
#include "iresearch/parser/peg/ast/table_alias.hpp"
#include "iresearch/parser/tableref/showref.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/tableref/joinref.hpp"
#include "iresearch/parser/tableref/match_recognize_ref.hpp"
#include "iresearch/parser/tableref/expressionlistref.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/parser/tableref/at_clause.hpp"
#include "iresearch/parser/query_node/set_operation_node.hpp"
#include "iresearch/parser/tableref/pivotref.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/statement/update_statement.hpp"
#include "iresearch/parser/statement/delete_statement.hpp"
#include "iresearch/parser/statement/copy_statement.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/query_node/update_query_node.hpp"
#include "iresearch/parser/query_node/delete_query_node.hpp"
#include "iresearch/parser/query_node/copy_query_node.hpp"

#include <absl/strings/match.h>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static bool IsDMLCTEQueryNode(QueryNodeType type) {
	return type == QueryNodeType::INSERT_QUERY_NODE || type == QueryNodeType::UPDATE_QUERY_NODE ||
	       type == QueryNodeType::DELETE_QUERY_NODE;
}

static void ValidateRecursiveCTEQueryNode(const QueryNode &query_node) {
	if (query_node.type == QueryNodeType::COPY_QUERY_NODE) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Recursive CTEs with COPY statements are not supported"));
	}
	if (IsDMLCTEQueryNode(query_node.type)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Recursive CTEs with DML statements are not supported"));
	}
}

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformSelectStatement(PEGTransformer &transformer,
                                                std::unique_ptr<SelectStatement> select_statement_internal) {
	if (!transformer.select_into_target) {
		return std::move(select_statement_internal);
	}
	auto into_target = std::move(transformer.select_into_target);
	auto info = std::make_unique<CreateTableInfo>(into_target->GetQualifiedName());
	info->on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
	info->query = std::move(select_statement_internal);
	auto create_statement = std::make_unique<CreateStatement>();
	create_statement->info = std::move(info);
	return std::move(create_statement);
}

static void PushSelectStatementInternalRemainder(PEGTransformer &transformer, GeneratedTransformProcess &process) {
	auto &list_pr = process.parse_result.Cast<ListParseResult>();
	auto &result_modifiers_opt = list_pr.Child<OptionalParseResult>(2);
	if (result_modifiers_opt.HasResult()) {
		process.PushChild({result_modifiers_opt.GetResult()}, 2);
	}
	transformer.select_depth++;
	process.PushChild({list_pr.GetChild(1)}, 1);
}

void PEGTransformerFactory::InitializeSelectStatementInternalTrampoline(PEGTransformer &transformer,
                                                                        GeneratedTransformProcess &process) {
	auto &list_pr = process.parse_result.Cast<ListParseResult>();
	process.ReserveChildSlots(3);
	auto &with_clause_opt = list_pr.Child<OptionalParseResult>(0);
	if (with_clause_opt.HasResult()) {
		process.manual_state = 0;
		process.PushChild({with_clause_opt.GetResult()}, 0);
		return;
	}
	process.manual_state = 1;
	PushSelectStatementInternalRemainder(transformer, process);
}

arena_ptr<TransformResultValue>
PEGTransformerFactory::FinalizeSelectStatementInternalTrampoline(PEGTransformer &transformer,
                                                                 GeneratedTransformProcess &process) {
	if (process.manual_state == 0) {
		auto &cte_map = process.GetResult<CommonTableExpressionMap>(0);
		if (!cte_map.map.empty()) {
			transformer.stored_cte_map.push_back(cte_map);
		}
		process.manual_state = 1;
		PushSelectStatementInternalRemainder(transformer, process);
		return nullptr;
	}
	transformer.select_depth--;

	CommonTableExpressionMap cte_map;
	if (process.child_results[0]) {
		if (!process.GetResult<CommonTableExpressionMap>(0).map.empty()) {
			// the CTEs are visible while transforming the select statement and its result modifiers
			transformer.stored_cte_map.pop_back();
		}
		cte_map = process.TakeResult<CommonTableExpressionMap>(0);
	}
	auto select_statement = process.TakeResult<std::unique_ptr<SelectStatement>>(1);
	if (!cte_map.map.empty()) {
		if (!select_statement->node->cte_map.map.empty()) {
			auto &list_pr = process.parse_result.Cast<ListParseResult>();
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("multiple WITH clauses not allowed"),
			                CURSOR_POS(list_pr.Child<OptionalParseResult>(0).GetResult().GetLocation()));
		}
		select_statement->node->cte_map = std::move(cte_map);
	}
	if (process.child_results[2]) {
		auto result_modifiers = process.TakeResult<std::vector<std::unique_ptr<ResultModifier>>>(2);
		for (auto &result_modifier : result_modifiers) {
			select_statement->node->modifiers.push_back(std::move(result_modifier));
		}
	}
	if (select_statement->node->type == QueryNodeType::SELECT_NODE) {
		auto &select_node = select_statement->node->Cast<SelectNode>();
		if (select_node.from_table->type == TableReferenceType::SHOW_REF) {
			auto &show_ref = select_node.from_table->Cast<ShowRef>();
			if (!select_statement->node->cte_map.map.empty()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG(magic_enum::enum_name(show_ref.show_type),
				                        " with CTE not allowed - wrap the statement in a subquery instead"));
			}
			if (!select_statement->node->modifiers.empty()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG(magic_enum::enum_name(show_ref.show_type),
				                        " with ORDER BY not allowed - wrap the statement in a subquery instead"));
			}
		}
	}
	return transformer.MakeResult<std::unique_ptr<SelectStatement>>(std::move(select_statement));
}

std::unique_ptr<SelectStatement> PEGTransformerFactory::TransformSelectSetOpChain(
    PEGTransformer &transformer, std::unique_ptr<SelectStatement> intersect_chain,
    std::optional<std::vector<std::pair<std::unique_ptr<SetOperationNode>, std::unique_ptr<SelectStatement>>>> select_set_op_chain_tail) {
	auto select = std::move(intersect_chain);
	if (!select_set_op_chain_tail) {
		return select;
	}
	for (auto &tail : *select_set_op_chain_tail) {
		auto setop_result = std::move(tail.first);
		auto right_select = std::move(tail.second);
		if (select->node->type == QueryNodeType::SET_OPERATION_NODE && select->node->modifiers.empty() &&
		    select->node->cte_map.map.empty()) {
			auto &existing = select->node->Cast<SetOperationNode>();
			if (existing.setop_type == setop_result->setop_type && existing.setop_all == setop_result->setop_all &&
			    (existing.setop_type == SetOperationType::UNION ||
			     existing.setop_type == SetOperationType::UNION_BY_NAME)) {
				existing.children.push_back(std::move(right_select->node));
				continue;
			}
		}
		transformer.AddDepth(1);
		setop_result->children.push_back(std::move(select->node));
		setop_result->children.push_back(std::move(right_select->node));
		select->node = std::move(setop_result);
	}
	return select;
}

std::pair<std::unique_ptr<SetOperationNode>, std::unique_ptr<SelectStatement>>
PEGTransformerFactory::TransformSelectSetOpChainTail(PEGTransformer &transformer,
                                                     std::unique_ptr<SetOperationNode> setop_clause,
                                                     std::unique_ptr<SelectStatement> intersect_chain) {
	return std::make_pair(std::move(setop_clause), std::move(intersect_chain));
}

std::unique_ptr<SelectStatement> PEGTransformerFactory::TransformIntersectChain(
    PEGTransformer &transformer, std::unique_ptr<SelectStatement> select_atom,
    std::optional<std::vector<std::pair<std::unique_ptr<SetOperationNode>, std::unique_ptr<SelectStatement>>>> intersect_chain_tail) {
	auto select = std::move(select_atom);
	if (!intersect_chain_tail) {
		return select;
	}
	for (auto &tail : *intersect_chain_tail) {
		transformer.AddDepth(1);
		auto intersect_node = std::move(tail.first);
		auto right_select = std::move(tail.second);
		intersect_node->children.push_back(std::move(select->node));
		intersect_node->children.push_back(std::move(right_select->node));
		select->node = std::move(intersect_node);
	}
	return select;
}

std::pair<std::unique_ptr<SetOperationNode>, std::unique_ptr<SelectStatement>>
PEGTransformerFactory::TransformIntersectChainTail(PEGTransformer &transformer,
                                                   std::unique_ptr<SetOperationNode> set_intersect_clause,
                                                   std::unique_ptr<SelectStatement> select_atom) {
	return std::make_pair(std::move(set_intersect_clause), std::move(select_atom));
}

std::unique_ptr<SetOperationNode> PEGTransformerFactory::TransformSetIntersectClause(PEGTransformer &transformer,
                                                                                const std::optional<bool> &distinct_or_all) {
	auto result = std::make_unique<SetOperationNode>();
	result->setop_type = SetOperationType::INTERSECT;
	if (distinct_or_all) {
		result->setop_all = !*distinct_or_all;
	}
	return result;
}

std::unique_ptr<SetOperationNode> PEGTransformerFactory::TransformSetopClause(PEGTransformer &transformer,
                                                                         const SetOperationType &setop_type,
                                                                         const std::optional<bool> &distinct_or_all,
                                                                         const bool &has_result) {
	auto result = std::make_unique<SetOperationNode>();
	result->setop_type = setop_type;
	if (distinct_or_all) {
		result->setop_all = !*distinct_or_all;
	}
	if (has_result) {
		if (result->setop_type == SetOperationType::UNION) {
			result->setop_type = SetOperationType::UNION_BY_NAME;
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Invalid combination of ", magic_enum::enum_name(result->setop_type), " and BY NAME"));
		}
	}
	return result;
}

SetOperationType PEGTransformerFactory::TransformSetopUnion(PEGTransformer &transformer) {
	return SetOperationType::UNION;
}

SetOperationType PEGTransformerFactory::TransformSetopExcept(PEGTransformer &transformer) {
	return SetOperationType::EXCEPT;
}

bool PEGTransformerFactory::TransformLateral(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformWithOrdinality(PEGTransformer &transformer) {
	return true;
}

static void PushSimpleSelectRemainder(GeneratedTransformProcess &process) {
	auto &list_pr = process.parse_result.Cast<ListParseResult>();
	auto &sample_clause_opt = list_pr.Child<OptionalParseResult>(6);
	if (sample_clause_opt.HasResult()) {
		process.PushChild({sample_clause_opt.GetResult()}, 6);
	}
	auto &qualify_clause_opt = list_pr.Child<OptionalParseResult>(5);
	if (qualify_clause_opt.HasResult()) {
		process.PushChild({qualify_clause_opt.GetResult()}, 5);
	}
	auto &having_clause_opt = list_pr.Child<OptionalParseResult>(3);
	if (having_clause_opt.HasResult()) {
		process.PushChild({having_clause_opt.GetResult()}, 3);
	}
	auto &group_by_clause_opt = list_pr.Child<OptionalParseResult>(2);
	if (group_by_clause_opt.HasResult()) {
		process.PushChild({group_by_clause_opt.GetResult()}, 2);
	}
	auto &where_clause_opt = list_pr.Child<OptionalParseResult>(1);
	if (where_clause_opt.HasResult()) {
		process.PushChild({where_clause_opt.GetResult()}, 1);
	}
	process.PushChild({list_pr.GetChild(0)}, 0);
}

void PEGTransformerFactory::InitializeSimpleSelectTrampoline(PEGTransformer &transformer,
                                                             GeneratedTransformProcess &process) {
	auto &list_pr = process.parse_result.Cast<ListParseResult>();
	process.ReserveChildSlots(7);
	transformer.window_clauses.emplace_back();
	auto &window_clause_opt = list_pr.Child<OptionalParseResult>(4);
	if (window_clause_opt.HasResult()) {
		process.manual_state = 0;
		process.PushChild({window_clause_opt.GetResult()}, 4);
		return;
	}
	process.manual_state = 1;
	PushSimpleSelectRemainder(process);
}

arena_ptr<TransformResultValue>
PEGTransformerFactory::FinalizeSimpleSelectTrampoline(PEGTransformer &transformer, GeneratedTransformProcess &process) {
	if (process.manual_state == 0) {
		process.TakeResult<std::vector<std::unique_ptr<ParsedExpression>>>(4);
		process.manual_state = 1;
		PushSimpleSelectRemainder(process);
		return nullptr;
	}

	auto select_node = process.TakeResult<std::unique_ptr<SelectNode>>(0);
	if (process.child_results[1]) {
		select_node->where_clause = process.TakeResult<std::unique_ptr<ParsedExpression>>(1);
	}
	if (process.child_results[2]) {
		auto group_by_node = process.TakeResult<GroupByNode>(2);
		if (group_by_node.group_expressions.size() == 1 && ExpressionIsEmptyStar(*group_by_node.group_expressions[0])) {
			select_node->aggregate_handling = AggregateHandling::FORCE_AGGREGATES;
			group_by_node.group_expressions.clear();
			group_by_node.grouping_sets.clear();
		}
		select_node->groups = std::move(group_by_node);
	}
	if (process.child_results[3]) {
		select_node->having = process.TakeResult<std::unique_ptr<ParsedExpression>>(3);
	}
	if (process.child_results[5]) {
		select_node->qualify = process.TakeResult<std::unique_ptr<ParsedExpression>>(5);
	}
	if (process.child_results[6]) {
		select_node->sample = process.TakeResult<std::unique_ptr<SampleOptions>>(6);
	}
	auto select_statement = std::make_unique<SelectStatement>();
	select_statement->node = std::move(select_node);
	D_ASSERT(!transformer.window_clauses.empty());
	transformer.window_clauses.pop_back();
	return transformer.MakeResult<std::unique_ptr<SelectStatement>>(std::move(select_statement));
}

FunctionArgument PEGTransformerFactory::TransformNamedFunctionArgument(PEGTransformer &transformer,
                                                                       MacroParameter named_parameter) {
	named_parameter.expression->SetAlias(named_parameter.name);
	// Distinguish "user wrote name := value" from "alias set for display"
	// so the macro binder doesn't misclassify args whose alias is an
	// auto-derived output label (e.g. ARRAY(subquery) sets alias="array").
	named_parameter.expression->SetNamedParameter();
	return FunctionArgument(named_parameter.name, std::move(named_parameter.expression));
}

FunctionArgument PEGTransformerFactory::TransformPositionalFunctionArgument(PEGTransformer &transformer,
                                                                            std::unique_ptr<ParsedExpression> expression) {
	return FunctionArgument(std::move(expression));
}

MacroParameter PEGTransformerFactory::TransformNamedParameter(PEGTransformer &transformer,
                                                              const Identifier &named_parameter_name,
                                                              const std::optional<LogicalType> &type,
                                                              std::unique_ptr<ParsedExpression> expression) {
	MacroParameter parameter;
	parameter.expression = std::move(expression);
	parameter.name = named_parameter_name;
	parameter.is_default = true;
	if (type) {
		parameter.type = *type;
	}
	return parameter;
}

std::unique_ptr<BaseTableRef> PEGTransformerFactory::TransformUnqualifiedBaseTableName(PEGTransformer &transformer,
                                                                                  const Identifier &table_name) {
	const auto description = TableDescription(QualifiedName(table_name));
	return std::make_unique<BaseTableRef>(description);
}

Identifier PEGTransformerFactory::TransformSchemaQualification(PEGTransformer &transformer,
                                                               const Identifier &schema_name) {
	return schema_name;
}

Identifier PEGTransformerFactory::TransformReservedSchemaQualification(PEGTransformer &transformer,
                                                                       const Identifier &reserved_schema_name) {
	return reserved_schema_name;
}

Identifier PEGTransformerFactory::TransformCatalogQualification(PEGTransformer &transformer,
                                                                const Identifier &catalog_name) {
	return catalog_name;
}

QualifiedName PEGTransformerFactory::TransformCatalogReservedSchemaIdentifier(
    PEGTransformer &transformer, const Identifier &catalog_qualification,
    const std::vector<Identifier> &reserved_schema_qualification, const Identifier &reserved_identifier_or_string_literal) {
	std::vector<Identifier> qualification;
	qualification.push_back(catalog_qualification);
	for (auto &schema : reserved_schema_qualification) {
		qualification.push_back(schema);
	}
	return QualifiedName(std::move(qualification), reserved_identifier_or_string_literal);
}

QualifiedName PEGTransformerFactory::TransformSchemaReservedIdentifierOrStringLiteral(
    PEGTransformer &transformer, const Identifier &schema_qualification,
    const Identifier &reserved_identifier_or_string_literal) {
	QualifiedName result({schema_qualification}, reserved_identifier_or_string_literal);
	return result;
}

void PEGTransformerFactory::InitializeTableRefTrampoline(PEGTransformer &transformer,
                                                         GeneratedTransformProcess &process) {
	auto &list_pr = process.parse_result.Cast<ListParseResult>();
	auto &join_or_pivot_opt = list_pr.Child<OptionalParseResult>(1);
	idx_t join_count = 0;
	if (join_or_pivot_opt.HasResult()) {
		join_count = join_or_pivot_opt.GetResult().Cast<RepeatParseResult>().GetChildren().size();
	}
	process.ReserveChildSlots(1 + join_count);
	if (join_count > 0) {
		auto repeat_children = join_or_pivot_opt.GetResult().Cast<RepeatParseResult>().GetChildren();
		for (idx_t i = repeat_children.size(); i > 0; i--) {
			auto child_idx = i - 1;
			process.PushChild({repeat_children[child_idx].get()}, 1 + child_idx);
		}
	}
	process.PushChild({list_pr.GetChild(0)}, 0);
}

arena_ptr<TransformResultValue> PEGTransformerFactory::FinalizeTableRefTrampoline(PEGTransformer &transformer,
                                                                                  GeneratedTransformProcess &process) {
	auto &list_pr = process.parse_result.Cast<ListParseResult>();
	auto inner_table_ref = process.TakeResult<std::unique_ptr<TableRef>>(0);
	auto &join_or_pivot_opt = list_pr.Child<OptionalParseResult>(1);
	if (!join_or_pivot_opt.HasResult()) {
		return transformer.MakeResult<std::unique_ptr<TableRef>>(std::move(inner_table_ref));
	}
	auto &repeat_join_or_pivot = join_or_pivot_opt.GetResult().Cast<RepeatParseResult>();
	auto repeat_children = repeat_join_or_pivot.GetChildren();
	transformer.AddDepth(repeat_children.size());
	for (idx_t i = 0; i < repeat_children.size(); i++) {
		auto transform_join_or_pivot = process.TakeResult<std::unique_ptr<TableRef>>(1 + i);
		if (transform_join_or_pivot->type == TableReferenceType::JOIN) {
			auto &join_ref = transform_join_or_pivot->Cast<JoinRef>();
			join_ref.left = std::move(inner_table_ref);
			inner_table_ref = std::move(transform_join_or_pivot);
		} else if (transform_join_or_pivot->type == TableReferenceType::PIVOT) {
			auto &pivot_ref = transform_join_or_pivot->Cast<PivotRef>();
			pivot_ref.source = std::move(inner_table_ref);
			inner_table_ref = std::move(transform_join_or_pivot);
		} else if (transform_join_or_pivot->type == TableReferenceType::MATCH_RECOGNIZE) {
			auto &match_recognize_ref = transform_join_or_pivot->Cast<MatchRecognizeRef>();
			match_recognize_ref.input = std::move(inner_table_ref);
			inner_table_ref = std::move(transform_join_or_pivot);
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unsupported TableRef type encountered: ",
			                        magic_enum::enum_name(transform_join_or_pivot->type)));
		}
	}
	return transformer.MakeResult<std::unique_ptr<TableRef>>(std::move(inner_table_ref));
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformTableUnpivotClauseBody(PEGTransformer &transformer,
                                                                            const std::vector<std::string> &unpivot_header,
                                                                            std::vector<PivotColumn> unpivot_value_list) {
	auto result = std::make_unique<PivotRef>();
	result->unpivot_names = StringsToIdentifiers(unpivot_header);
	result->pivots = std::move(unpivot_value_list);
	if (result->pivots.size() > 1) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("UNPIVOT requires a single pivot element"));
	}
	return std::move(result);
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformTableUnpivotClause(PEGTransformer &transformer,
                                                                        const std::optional<bool> &include_or_exclude_nulls,
                                                                        std::unique_ptr<TableRef> table_unpivot_clause_body,
                                                                        const std::optional<TableAlias> &table_alias) {
	auto &result = table_unpivot_clause_body->Cast<PivotRef>();
	result.include_nulls = include_or_exclude_nulls.value_or(false);
	if (table_alias) {
		result.alias = table_alias->name;
		result.column_name_alias = table_alias->column_name_alias;
	}
	return table_unpivot_clause_body;
}

bool PEGTransformerFactory::TransformPivotInList(std::unique_ptr<ParsedExpression> &expr, PivotColumnEntry &entry) {
	auto initial_size = entry.values.size();
	switch (expr->GetExpressionType()) {
	case ExpressionType::COLUMN_REF: {
		auto &colref = expr->Cast<ColumnRefExpression>();
		if (colref.IsQualified()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
			                ERR_MSG("PIVOT IN list cannot contain qualified column references"),
			                CURSOR_POS(expr->GetQueryLocation()));
		}
		entry.values.emplace_back(colref.GetColumnName());
		return true;
	}
	case ExpressionType::FUNCTION: {
		auto &function = expr->Cast<FunctionExpression>();
		if (function.FunctionName() != "row" || function.GetArgumentsMutable().empty()) {
			return false;
		}
		for (auto &child : function.GetArgumentsMutable()) {
			if (!TransformPivotInList(child.GetExpressionMutable(), entry)) {
				entry.values.resize(initial_size);
				return false;
			}
		}
		return true;
	}
	default:
		// constants and other expressions are kept as-is and folded by the binder
		return false;
	}
}

static bool PivotEntryIsTuple(const PivotColumnEntry &entry) {
	if (entry.values.size() > 1) {
		return true;
	}
	if (!entry.expr || entry.expr->GetExpressionType() != ExpressionType::FUNCTION) {
		return false;
	}
	auto &function = entry.expr->Cast<FunctionExpression>();
	return function.FunctionName() == "row";
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformTablePivotClauseBody(
    PEGTransformer &transformer, std::vector<std::unique_ptr<ParsedExpression>> target_list, std::vector<PivotColumn> pivot_value_list,
    const std::optional<std::vector<std::string>> &pivot_group_by_list) {
	auto result = std::make_unique<PivotRef>();
	result->aggregates = std::move(target_list);
	result->pivots = std::move(pivot_value_list);
	if (pivot_group_by_list) {
		result->groups = StringsToIdentifiers(*pivot_group_by_list);
	}
	return std::move(result);
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformTablePivotClause(PEGTransformer &transformer,
                                                                      std::unique_ptr<TableRef> table_pivot_clause_body,
                                                                      const std::optional<TableAlias> &table_alias) {
	auto &result = table_pivot_clause_body->Cast<PivotRef>();
	if (table_alias) {
		result.alias = table_alias->name;
		result.column_name_alias = table_alias->column_name_alias;
	}
	return table_pivot_clause_body;
}

PivotColumn PEGTransformerFactory::TransformPivotEnumTarget(PEGTransformer &transformer, const Identifier &identifier) {
	PivotColumn result;
	result.pivot_enum = identifier;
	return result;
}

PivotColumn PEGTransformerFactory::TransformPivotListTarget(PEGTransformer &transformer,
                                                            std::vector<PivotColumnEntry> pivot_target_list) {
	PivotColumn result;
	result.entries = std::move(pivot_target_list);
	return result;
}

PivotColumn PEGTransformerFactory::TransformPivotValueList(PEGTransformer &transformer,
                                                           std::unique_ptr<ParsedExpression> pivot_header,
                                                           PivotColumn pivot_value_target) {
	auto result = std::move(pivot_value_target);
	auto pivot_expression = std::move(pivot_header);
	if (pivot_expression->GetExpressionClass() != ExpressionClass::FUNCTION) {
		result.pivot_expressions.push_back(std::move(pivot_expression));
		return result;
	}
	auto &func_expr = pivot_expression->Cast<FunctionExpression>();
	if (func_expr.FunctionName() != "row") {
		result.pivot_expressions.push_back(std::move(pivot_expression));
		return result;
	}
	// Unpack row() only when IN list entries are tuples (multi-value).
	// For scalar IN entries like IN ('xx'), keep row() as a single compound expression
	// so pivot_expressions.size() matches entry.values.size() (both 1).
	bool has_tuple_entries = false;
	for (auto &entry : result.entries) {
		if (PivotEntryIsTuple(entry)) {
			has_tuple_entries = true;
			break;
		}
	}
	if (has_tuple_entries) {
		for (auto &child : func_expr.GetArgumentsMutable()) {
			result.pivot_expressions.emplace_back(std::move(child.GetExpressionMutable()));
		}
	} else {
		result.pivot_expressions.push_back(std::move(pivot_expression));
	}
	return result;
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformRegularJoinClause(PEGTransformer &transformer,
                                                                       const std::optional<bool> &asof,
                                                                       const std::optional<JoinType> &join_type,
                                                                       std::unique_ptr<TableRef> table_ref,
                                                                       JoinQualifier join_qualifier) {
	auto result = std::make_unique<JoinRef>();
	if (asof.value_or(false)) {
		result->ref_type = JoinRefType::ASOF;
	}
	result->type = join_type.value_or(JoinType::INNER);
	result->right = std::move(table_ref);
	if (join_qualifier.on_clause) {
		result->condition = std::move(join_qualifier.on_clause);
	} else if (!join_qualifier.using_columns.empty()) {
		result->using_columns = std::move(join_qualifier.using_columns);
	} else {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Invalid join qualifier found."));
	}
	return std::move(result);
}

//! Shared builder for both NEAREST BY alternatives (aliased and bare target).
static std::unique_ptr<TableRef> BuildNearestJoin(const std::optional<JoinType> &join_type, std::unique_ptr<TableRef> table_ref,
                                             const std::optional<bool> &approx_or_exact,
                                             std::optional<std::unique_ptr<ParsedExpression>> number_literal,
                                             const OrderType &distance_or_similarity,
                                             std::unique_ptr<ParsedExpression> expression) {
	auto result = std::make_unique<JoinRef>(JoinRefType::NEAREST);
	result->type = join_type.value_or(JoinType::INNER);
	if (result->type != JoinType::INNER && result->type != JoinType::LEFT) {
		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		    ERR_MSG("NEAREST BY only supports INNER and LEFT OUTER joins, not ", magic_enum::enum_name(result->type)));
	}
	if (number_literal) {
		auto &literal = (*number_literal)->Cast<ConstantExpression>().GetLiteral();
		auto literal_text = literal.ToValue().ToString();
		int64_t count = 0;
		literal.TryGetInt64(count);
		if (count < 1) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("NEAREST expects a positive integer literal, got \"", literal_text, "\""));
		}
		result->nearest_count = NumericCast<idx_t>(count);
	}
	result->nearest_order_type = distance_or_similarity;
	result->nearest_approx = approx_or_exact.value_or(false);
	result->ranking_expression = std::move(expression);
	result->right = std::move(table_ref);
	return std::move(result);
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformNearestJoinAliased(
    PEGTransformer &transformer, const std::optional<JoinType> &join_type, std::unique_ptr<TableRef> table_ref,
    const std::optional<bool> &approx_or_exact, std::optional<std::unique_ptr<ParsedExpression>> number_literal,
    const OrderType &distance_or_similarity, std::unique_ptr<ParsedExpression> expression) {
	return BuildNearestJoin(join_type, std::move(table_ref), approx_or_exact, std::move(number_literal),
	                        distance_or_similarity, std::move(expression));
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformNearestJoinBare(
    PEGTransformer &transformer, const std::optional<JoinType> &join_type, std::unique_ptr<TableRef> nearest_bare_table_ref,
    const std::optional<bool> &approx_or_exact, std::optional<std::unique_ptr<ParsedExpression>> number_literal,
    const OrderType &distance_or_similarity, std::unique_ptr<ParsedExpression> expression) {
	return BuildNearestJoin(join_type, std::move(nearest_bare_table_ref), approx_or_exact, std::move(number_literal),
	                        distance_or_similarity, std::move(expression));
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformNearestValuesRef(PEGTransformer &transformer,
                                                                      std::unique_ptr<SelectStatement> values_clause) {
	return std::make_unique<SubqueryRef>(std::move(values_clause));
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformNearestTableFunction(
    PEGTransformer &transformer, const std::optional<bool> &lateral, const QualifiedName &qualified_table_function,
    std::vector<FunctionArgument> table_function_arguments, const std::optional<bool> &with_ordinality) {
	auto result = std::make_unique<TableFunctionRef>();
	result->with_ordinality =
	    with_ordinality.value_or(false) ? OrdinalityType::WITH_ORDINALITY : OrdinalityType::WITHOUT_ORDINALITY;
	result->function = std::make_unique<FunctionExpression>(qualified_table_function, std::move(table_function_arguments));
	return std::move(result);
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformNearestTableSubquery(PEGTransformer &transformer,
                                                                          const std::optional<bool> &lateral,
                                                                          std::unique_ptr<TableRef> subquery_reference) {
	return subquery_reference;
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformNearestBaseTableRef(
    PEGTransformer &transformer, std::unique_ptr<BaseTableRef> base_table_name, std::optional<std::unique_ptr<AtClause>> at_clause,
    std::optional<std::unique_ptr<SampleOptions>> sample_clause) {
	if (at_clause) {
		base_table_name->at_clause = std::move(*at_clause);
	}
	if (sample_clause) {
		base_table_name->sample = std::move(*sample_clause);
	}
	return std::move(base_table_name);
}

std::unique_ptr<TableRef>
PEGTransformerFactory::TransformNearestParensTableRef(PEGTransformer &transformer, std::unique_ptr<TableRef> table_ref,
                                                      std::optional<std::unique_ptr<SampleOptions>> sample_clause) {
	if (!sample_clause) {
		return table_ref;
	}
	auto select_statement = std::make_unique<SelectStatement>();
	auto select_node = std::make_unique<SelectNode>();
	select_node->select_list.push_back(std::make_unique<StarExpression>());
	select_node->from_table = std::move(table_ref);
	select_statement->node = std::move(select_node);
	auto subquery = std::make_unique<SubqueryRef>(std::move(select_statement));
	subquery->sample = std::move(*sample_clause);
	return std::move(subquery);
}

bool PEGTransformerFactory::TransformNearestApprox(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformNearestExact(PEGTransformer &transformer) {
	return false;
}

OrderType PEGTransformerFactory::TransformNearestDistance(PEGTransformer &transformer) {
	return OrderType::ASCENDING;
}

OrderType PEGTransformerFactory::TransformNearestSimilarity(PEGTransformer &transformer) {
	return OrderType::DESCENDING;
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformJoinByClause(PEGTransformer &transformer, const std::string &col_label,
                                                                  std::unique_ptr<TableRef> table_ref,
                                                                  JoinQualifier join_qualifier) {
	auto result = std::make_unique<JoinRef>();
	// resolve the join type name against the JoinType enum (case-insensitive); accept an optional `_join` suffix,
	// so e.g. `mark` and `mark_join` are equivalent.
	auto type_name = col_label;
	if (absl::EndsWithIgnoreCase(type_name, "_join")) {
		type_name = type_name.substr(0, type_name.size() - 5);
	}
	result->type = EnumFromString<JoinType>(type_name);
	if (result->type == JoinType::INVALID) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("\"", col_label, "\" is not a valid join type for JOIN BY"));
	}
	result->right = std::move(table_ref);
	if (join_qualifier.on_clause) {
		result->condition = std::move(join_qualifier.on_clause);
	} else if (!join_qualifier.using_columns.empty()) {
		result->using_columns = std::move(join_qualifier.using_columns);
	} else {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Invalid join qualifier found."));
	}
	return std::move(result);
}

bool PEGTransformerFactory::TransformAsof(PEGTransformer &transformer) {
	return true;
}

JoinType PEGTransformerFactory::TransformFullJoin(PEGTransformer &transformer, const bool &has_result) {
	return JoinType::OUTER;
}

JoinType PEGTransformerFactory::TransformLeftJoin(PEGTransformer &transformer, const bool &has_result) {
	return JoinType::LEFT;
}

JoinType PEGTransformerFactory::TransformRightJoin(PEGTransformer &transformer, const bool &has_result) {
	return JoinType::RIGHT;
}

JoinType PEGTransformerFactory::TransformSemiJoin(PEGTransformer &transformer) {
	return JoinType::SEMI;
}

JoinType PEGTransformerFactory::TransformAntiJoin(PEGTransformer &transformer) {
	return JoinType::ANTI;
}

JoinType PEGTransformerFactory::TransformInnerJoin(PEGTransformer &transformer) {
	return JoinType::INNER;
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformTableFunctionLateralOpt(
    PEGTransformer &transformer, const std::optional<bool> &lateral, const QualifiedName &qualified_table_function,
    std::vector<FunctionArgument> table_function_arguments, const std::optional<bool> &with_ordinality,
    const std::optional<TableAlias> &table_alias) {
	auto result = std::make_unique<TableFunctionRef>();

	result->with_ordinality =
	    with_ordinality.value_or(false) ? OrdinalityType::WITH_ORDINALITY : OrdinalityType::WITHOUT_ORDINALITY;
	result->function = std::make_unique<FunctionExpression>(qualified_table_function, std::move(table_function_arguments));
	if (table_alias) {
		result->alias = table_alias->name;
		result->column_name_alias = table_alias->column_name_alias;
	}
	return std::move(result);
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformTableFunctionAliasColon(
    PEGTransformer &transformer, const Identifier &table_alias_colon, const QualifiedName &qualified_table_function,
    std::vector<FunctionArgument> table_function_arguments, const std::optional<bool> &with_ordinality,
    std::optional<std::unique_ptr<SampleOptions>> sample_clause) {
	auto result = std::make_unique<TableFunctionRef>();
	result->with_ordinality =
	    with_ordinality.value_or(false) ? OrdinalityType::WITH_ORDINALITY : OrdinalityType::WITHOUT_ORDINALITY;
	result->function = std::make_unique<FunctionExpression>(qualified_table_function, std::move(table_function_arguments));
	result->alias = table_alias_colon;
	if (sample_clause) {
		result->sample = std::move(*sample_clause);
	}
	return std::move(result);
}

std::string PEGTransformerFactory::TransformVersionAtUnit(PEGTransformer &transformer) {
	return "VERSION";
}

std::string PEGTransformerFactory::TransformTimestampAtUnit(PEGTransformer &transformer) {
	return "TIMESTAMP";
}

OrderType PEGTransformerFactory::TransformDescendingOrder(PEGTransformer &transformer) {
	return OrderType::DESCENDING;
}

OrderType PEGTransformerFactory::TransformAscendingOrder(PEGTransformer &transformer) {
	return OrderType::ASCENDING;
}

OrderByNullType PEGTransformerFactory::TransformNullsFirst(PEGTransformer &transformer) {
	return OrderByNullType::NULLS_FIRST;
}

OrderByNullType PEGTransformerFactory::TransformNullsLast(PEGTransformer &transformer) {
	return OrderByNullType::NULLS_LAST;
}

std::unique_ptr<ResultModifier> PEGTransformerFactory::VerifyLimitOffset(LimitPercentResult &limit,
                                                                    LimitPercentResult &offset) {
	if (offset.is_percent) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Percentage for offsets are not supported."));
	}
	auto result = std::make_unique<LimitModifier>();
	result->limit_type = limit.is_percent ? LimitValueType::PERCENTAGE : LimitValueType::ROW_COUNT;
	if (limit.expression) {
		result->limit = std::move(limit.expression);
	}
	if (offset.expression) {
		result->offset = std::move(offset.expression);
	}
	if (!result->limit && !result->offset) {
		return nullptr;
	}
	return std::move(result);
}

LimitPercentResult PEGTransformerFactory::TransformLimitExpression(PEGTransformer &transformer,
                                                                   std::unique_ptr<ParsedExpression> expression,
                                                                   const bool &has_result) {
	LimitPercentResult result;
	result.expression = std::move(expression);
	result.is_percent = has_result;
	return result;
}

struct GroupingExpressionMap {
	parsed_expression_map_t<ProjectionIndex> map;
};

static void CheckGroupingSetMax(idx_t count) {
	static constexpr const idx_t MAX_GROUPING_SETS = 65535;
	if (count > MAX_GROUPING_SETS) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_STATEMENT_TOO_COMPLEX),
		                ERR_MSG("Maximum grouping set count of ", MAX_GROUPING_SETS, " exceeded"));
	}
}

static void CheckGroupingSetCubes(idx_t current_count, idx_t cube_count) {
	idx_t combinations = 1;
	for (idx_t i = 0; i < cube_count; i++) {
		combinations *= 2;
		CheckGroupingSetMax(current_count + combinations);
	}
}

static GroupingSet VectorToGroupingSet(std::vector<ProjectionIndex> &indexes) {
	GroupingSet result;
	for (idx_t i = 0; i < indexes.size(); i++) {
		result.insert(indexes[i]);
	}
	return result;
}

void PEGTransformerFactory::AddGroupByExpression(std::unique_ptr<ParsedExpression> expression, GroupingExpressionMap &map,
                                                 GroupByNode &result, std::vector<ProjectionIndex> &result_set) {
	if (expression->GetExpressionType() == ExpressionType::FUNCTION) {
		auto &func = expression->Cast<FunctionExpression>();
		if (func.FunctionName() == "row") {
			for (auto &child : func.GetArgumentsMutable()) {
				AddGroupByExpression(std::move(child.GetExpressionMutable()), map, result, result_set);
			}
			return;
		}
	}
	auto entry = map.map.find(*expression);
	ProjectionIndex result_idx;
	if (entry == map.map.end()) {
		result_idx = ProjectionIndex(result.group_expressions.size());
		map.map[*expression] = result_idx;
		result.group_expressions.push_back(std::move(expression));
	} else {
		result_idx = entry->second;
	}
	result_set.push_back(result_idx);
}

static void AddCubeSets(const GroupingSet &current_set, std::vector<GroupingSet> &cube_sets,
                        std::vector<GroupingSet> &result_sets, idx_t start_idx = 0) {
	CheckGroupingSetMax(result_sets.size());
	result_sets.push_back(current_set);
	for (idx_t k = start_idx; k < cube_sets.size(); k++) {
		auto child_set = current_set;
		child_set.insert(cube_sets[k].begin(), cube_sets[k].end());
		AddCubeSets(child_set, cube_sets, result_sets, k + 1);
	}
}

std::vector<GroupingSet> PEGTransformerFactory::GroupByExpressionUnfolding(GroupByExpressionInfo &group_by_expr,
                                                                      GroupingExpressionMap &map, GroupByNode &result) {
	std::vector<GroupingSet> result_sets;
	if (group_by_expr.type == GroupByExpressionInfoType::EMPTY) {
		result_sets.emplace_back();

	} else if (group_by_expr.type == GroupByExpressionInfoType::EXPRESSION) {
		std::vector<ProjectionIndex> indexes;
		AddGroupByExpression(std::move(group_by_expr.expression), map, result, indexes);
		result_sets.push_back(VectorToGroupingSet(indexes));
	} else if (group_by_expr.type == GroupByExpressionInfoType::GROUPING_SETS) {
		for (auto &child_expr : group_by_expr.children) {
			auto child_sets = GroupByExpressionUnfolding(child_expr, map, result);
			result_sets.insert(result_sets.end(), child_sets.begin(), child_sets.end());
		}
	} else if (group_by_expr.type == GroupByExpressionInfoType::CUBE ||
	           group_by_expr.type == GroupByExpressionInfoType::ROLLUP) {
		if (group_by_expr.expressions.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("CUBE or ROLLUP column list cannot be empty"));
		}

		std::vector<GroupingSet> unfolding_sets;
		for (auto &expr : group_by_expr.expressions) {
			std::vector<ProjectionIndex> indexes;
			AddGroupByExpression(std::move(expr), map, result, indexes);

			GroupingSet s;
			for (auto idx : indexes) {
				s.insert(idx);
			}
			unfolding_sets.push_back(std::move(s));
		}

		if (group_by_expr.type == GroupByExpressionInfoType::CUBE) {
			CheckGroupingSetCubes(result_sets.size(), unfolding_sets.size());
			GroupingSet current_set;
			AddCubeSets(current_set, unfolding_sets, result_sets, 0);
		} else {
			GroupingSet current_set;
			result_sets.push_back(current_set);
			for (idx_t i = 0; i < unfolding_sets.size(); i++) {
				current_set.insert(unfolding_sets[i].begin(), unfolding_sets[i].end());
				result_sets.push_back(current_set);
			}
		}
	}
	return result_sets;
}

std::string PEGTransformerFactory::TransformCubeKeyword(PEGTransformer &transformer) {
	return "CUBE";
}

std::string PEGTransformerFactory::TransformRollupKeyword(PEGTransformer &transformer) {
	return "ROLLUP";
}

GroupByNode PEGTransformerFactory::TransformGroupByList(PEGTransformer &transformer,
                                                        std::vector<GroupByExpressionInfo> group_by_expression) {
	GroupByNode result;
	GroupingExpressionMap map;

	for (auto &group_by_expr : group_by_expression) {
		std::vector<GroupingSet> next_sets = GroupByExpressionUnfolding(group_by_expr, map, result);

		if (result.grouping_sets.empty()) {
			result.grouping_sets = std::move(next_sets);
		} else if (next_sets.size() == 1) {
			for (auto &current_set : result.grouping_sets) {
				current_set.insert(next_sets[0].begin(), next_sets[0].end());
			}
		} else {
			std::vector<GroupingSet> new_sets;
			idx_t grouping_set_count = result.grouping_sets.size() * next_sets.size();
			CheckGroupingSetMax(grouping_set_count);
			new_sets.reserve(grouping_set_count);

			for (auto &current_set : result.grouping_sets) {
				for (auto &next_set : next_sets) {
					GroupingSet combined_set;
					combined_set.insert(current_set.begin(), current_set.end());
					combined_set.insert(next_set.begin(), next_set.end());
					new_sets.push_back(std::move(combined_set));
				}
			}
			result.grouping_sets = std::move(new_sets);
		}
	}
	return result;
}

GroupByExpressionInfo PEGTransformerFactory::TransformGroupByBaseExpression(PEGTransformer &transformer,
                                                                            std::unique_ptr<ParsedExpression> expression) {
	GroupByExpressionInfo result;
	result.type = GroupByExpressionInfoType::EXPRESSION;
	result.expression = std::move(expression);
	return result;
}

GroupByExpressionInfo PEGTransformerFactory::TransformEmptyGroupingItem(PEGTransformer &transformer) {
	GroupByExpressionInfo result;
	result.type = GroupByExpressionInfoType::EMPTY;
	return result;
}

GroupByExpressionInfo
PEGTransformerFactory::TransformCubeOrRollupClause(PEGTransformer &transformer, const std::string &cube_or_rollup,
                                                   std::optional<std::vector<std::unique_ptr<ParsedExpression>>> expression) {
	GroupByExpressionInfo result;
	result.type = absl::EqualsIgnoreCase(cube_or_rollup, "CUBE") ? GroupByExpressionInfoType::CUBE
	                                                           : GroupByExpressionInfoType::ROLLUP;
	if (expression) {
		result.expressions = std::move(*expression);
	}
	return result;
}

GroupByExpressionInfo
PEGTransformerFactory::TransformGroupingSetsClause(PEGTransformer &transformer,
                                                   std::vector<GroupByExpressionInfo> group_by_expression) {
	GroupByExpressionInfo result;
	result.type = GroupByExpressionInfoType::GROUPING_SETS;
	result.children = std::move(group_by_expression);
	return result;
}

void PEGTransformerFactory::InitializeWithClauseTrampoline(PEGTransformer &transformer,
                                                           GeneratedTransformProcess &process) {
	auto &list_pr = process.parse_result.Cast<ListParseResult>();
	auto with_statement_list = ExtractParseResultsFromList(list_pr.Child<ListParseResult>(2));
	process.ReserveChildSlots(with_statement_list.size());
	for (idx_t i = with_statement_list.size(); i > 0; i--) {
		auto child_idx = i - 1;
		process.PushChild({with_statement_list[child_idx].get()}, child_idx);
	}
}

arena_ptr<TransformResultValue>
PEGTransformerFactory::FinalizeWithClauseTrampoline(PEGTransformer &transformer, GeneratedTransformProcess &process) {
	auto &list_pr = process.parse_result.Cast<ListParseResult>();
	bool is_recursive = list_pr.Child<OptionalParseResult>(1).HasResult();
	CommonTableExpressionMap result;
	for (idx_t entry_idx = 0; entry_idx < process.child_results.size(); entry_idx++) {
		auto with_entry = process.TakeResult<std::pair<Identifier, std::unique_ptr<CommonTableExpressionInfo>>>(entry_idx);
		if (is_recursive) {
			auto &query_node = with_entry.second->query_node;
			if (!query_node) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG("Recursive CTEs with DML statements are not supported"));
			}
			ValidateRecursiveCTEQueryNode(*query_node);
			query_node = ToRecursiveCTE(std::move(query_node), with_entry.first, with_entry.second->aliases,
			                            with_entry.second->key_targets);
		}
		auto &cte_name = with_entry.first;
		auto it = result.map.find(cte_name);
		if (it != result.map.end()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_ALIAS),
			                ERR_MSG("Duplicate CTE name ", SQLQuotedIdentifier::ToString(cte_name)));
		}
		result.map.insert(with_entry.first, std::move(with_entry.second));
	}
	return transformer.MakeResult<CommonTableExpressionMap>(std::move(result));
}

std::pair<Identifier, std::unique_ptr<CommonTableExpressionInfo>>
PEGTransformerFactory::TransformWithStatement(PEGTransformer &transformer, const Identifier &col_id_or_string,
                                              const std::optional<std::vector<std::string>> &column_aliases,
                                              std::optional<std::vector<std::unique_ptr<ParsedExpression>>> using_key,
                                              const std::optional<bool> &materialized, std::unique_ptr<TableRef> cte_body) {
	auto result = std::make_unique<CommonTableExpressionInfo>();
	auto cte_name = col_id_or_string;
	if (column_aliases) {
		result->aliases = StringsToIdentifiers(*column_aliases);
	}
	if (using_key) {
		result->key_targets = std::move(*using_key);
	}
	if (materialized) {
		// If this has a result, we know it is either NEVER or ALWAYS
		if (*materialized) {
			result->materialized = CTEMaterialize::CTE_MATERIALIZE_NEVER;
		} else {
			result->materialized = CTEMaterialize::CTE_MATERIALIZE_ALWAYS;
		}
	}
	D_ASSERT(cte_body->type == TableReferenceType::SUBQUERY);
	auto subquery_ref = irs::utils::downCast<SubqueryRef>(std::move(cte_body));
	result->query_node = std::move(subquery_ref->subquery->node);
	return std::make_pair(cte_name, std::move(result));
}

std::unique_ptr<TableRef>
PEGTransformerFactory::TransformCTESelectBody(PEGTransformer &transformer,
                                              std::unique_ptr<SelectStatement> select_statement_internal) {
	return std::make_unique<SubqueryRef>(std::move(select_statement_internal));
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformCTEDMLBody(PEGTransformer &transformer,
                                                                std::unique_ptr<SQLStatement> statement) {
	std::unique_ptr<QueryNode> query_node;
	switch (statement->type) {
	case StatementType::INSERT_STATEMENT:
		query_node = irs::utils::downCast<QueryNode>(std::move(statement->Cast<InsertStatement>().node));
		break;
	case StatementType::UPDATE_STATEMENT:
		query_node = irs::utils::downCast<QueryNode>(std::move(statement->Cast<UpdateStatement>().node));
		break;
	case StatementType::DELETE_STATEMENT:
		query_node = irs::utils::downCast<QueryNode>(std::move(statement->Cast<DeleteStatement>().node));
		break;
	case StatementType::COPY_STATEMENT: {
		auto &copy = statement->Cast<CopyStatement>();
		if (copy.info->is_from) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("COPY FROM cannot be used as a CTE body"));
		}
		query_node = std::make_unique<CopyQueryNode>(std::move(copy.info));
		break;
	}
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("A CTE body must be a SELECT, INSERT, UPDATE, DELETE, or COPY TO statement"));
	}
	auto select_statement = std::make_unique<SelectStatement>();
	select_statement->node = std::move(query_node);
	return std::make_unique<SubqueryRef>(std::move(select_statement));
}

bool PEGTransformerFactory::TransformMaterialized(PEGTransformer &transformer, const bool &has_result) {
	return has_result;
}

void PEGTransformerFactory::InitializeWindowDefinitionTrampoline(PEGTransformer &transformer,
                                                                 GeneratedTransformProcess &process) {
	auto &list_pr = process.parse_result.Cast<ListParseResult>();
	transformer.in_window_definition = true;
	process.ReserveChildSlots(1);
	process.PushChild({list_pr.GetChild(2)}, 0);
}

arena_ptr<TransformResultValue>
PEGTransformerFactory::FinalizeWindowDefinitionTrampoline(PEGTransformer &transformer,
                                                          GeneratedTransformProcess &process) {
	auto &list_pr = process.parse_result.Cast<ListParseResult>();
	auto window_function = process.TakeResult<std::unique_ptr<WindowExpression>>(0);
	transformer.in_window_definition = false;
	auto window_name = list_pr.Child<IdentifierParseResult>(0).identifier;
	transformer.RegisterWindowClause(window_name, list_pr.GetChild(2).location, *window_function);
	std::unique_ptr<ParsedExpression> result = std::move(window_function);
	return transformer.MakeResult<std::unique_ptr<ParsedExpression>>(std::move(result));
}

static void SetSampleSize(SampleOptions &options, const Value &value, bool percentage) {
	options.is_percentage = percentage;
	if (percentage) {
		auto percent = value.GetValue<double>();
		if (percent > 100) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TABLESAMPLE_ARGUMENT),
			                ERR_MSG("Sample sample_size ", percent, " out of range, must be between 0 and 100"));
		}
		options.sample_size = Value::DOUBLE(percent);
		options.method = SampleMethod::SYSTEM_SAMPLE;
	} else {
		auto rows = value.GetValue<int64_t>();
		if (value.GetValue<uint64_t>() > SampleOptions::MAX_SAMPLE_ROWS) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TABLESAMPLE_ARGUMENT),
			                ERR_MSG("Sample rows ", rows, " out of range, must be between 0 and ",
			                        SampleOptions::MAX_SAMPLE_ROWS));
		}
		options.sample_size = Value::BIGINT(rows);
		options.method = SampleMethod::RESERVOIR_SAMPLE;
	}
}

std::unique_ptr<SampleOptions> PEGTransformerFactory::TransformSampleEntryFunction(
    PEGTransformer &transformer, const std::optional<SampleMethod> &sample_function, std::unique_ptr<SampleOptions> sample_count,
    const std::optional<optional_idx> &repeatable_sample) {
	if (sample_count->method == SampleMethod::INVALID) {
		const auto value = sample_count->sample_size;
		SetSampleSize(*sample_count, value,
		              sample_function && (*sample_function == SampleMethod::SYSTEM_SAMPLE ||
		                                  *sample_function == SampleMethod::BERNOULLI_SAMPLE));
	}
	if (sample_function) {
		sample_count->method = *sample_function;
	}
	if (repeatable_sample) {
		sample_count->seed = *repeatable_sample;
		sample_count->repeatable = true;
	}
	return sample_count;
}

std::unique_ptr<SampleOptions>
PEGTransformerFactory::TransformSampleEntryCount(PEGTransformer &transformer, std::unique_ptr<SampleOptions> sample_count,
                                                 const std::optional<std::pair<SampleMethod, optional_idx>> &sample_properties) {
	if (sample_count->method == SampleMethod::INVALID) {
		const auto value = sample_count->sample_size;
		SetSampleSize(*sample_count, value, false);
	}
	if (sample_properties) {
		sample_count->method = sample_properties->first;
		sample_count->seed = sample_properties->second;
		if (sample_count->seed.IsValid()) {
			sample_count->repeatable = true;
		}
	}
	return sample_count;
}

bool PEGTransformerFactory::TransformSamplePercentage(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformSampleRows(PEGTransformer &transformer) {
	return false;
}

std::unique_ptr<SelectStatement>
PEGTransformerFactory::TransformSelectParens(PEGTransformer &transformer,
                                             std::unique_ptr<SelectStatement> select_statement_internal) {
	return select_statement_internal;
}

std::vector<std::unique_ptr<ResultModifier>>
PEGTransformerFactory::TransformResultModifiers(PEGTransformer &transformer,
                                                std::optional<std::vector<OrderByNode>> order_by_clause,
                                                std::optional<std::unique_ptr<ResultModifier>> limit_offset) {
	std::vector<std::unique_ptr<ResultModifier>> result;
	if (order_by_clause) {
		auto order_modifier = std::make_unique<OrderModifier>();
		order_modifier->orders = std::move(*order_by_clause);
		result.push_back(std::move(order_modifier));
	}
	if (limit_offset) {
		result.push_back(std::move(*limit_offset));
	}
	return result;
}

std::unique_ptr<ResultModifier>
PEGTransformerFactory::TransformLimitOffsetClause(PEGTransformer &transformer, LimitPercentResult limit_clause,
                                                  std::optional<LimitPercentResult> offset_clause) {
	LimitPercentResult empty_offset;
	return VerifyLimitOffset(limit_clause, offset_clause ? *offset_clause : empty_offset);
}

std::unique_ptr<ResultModifier>
PEGTransformerFactory::TransformOffsetLimitClause(PEGTransformer &transformer, LimitPercentResult offset_clause,
                                                  std::optional<LimitPercentResult> limit_clause) {
	LimitPercentResult empty_limit;
	return VerifyLimitOffset(limit_clause ? *limit_clause : empty_limit, offset_clause);
}

std::unique_ptr<ResultModifier> PEGTransformerFactory::TransformOffsetFetchClause(PEGTransformer &transformer,
                                                                             LimitPercentResult offset_clause,
                                                                             LimitPercentResult fetch_clause) {
	return VerifyLimitOffset(fetch_clause, offset_clause);
}

std::unique_ptr<ResultModifier> PEGTransformerFactory::TransformFetchOffsetClause(PEGTransformer &transformer,
                                                                             LimitPercentResult fetch_clause,
                                                                             LimitPercentResult offset_clause) {
	return VerifyLimitOffset(fetch_clause, offset_clause);
}

std::unique_ptr<ResultModifier> PEGTransformerFactory::TransformFetchOnlyClause(PEGTransformer &transformer,
                                                                           LimitPercentResult fetch_clause) {
	LimitPercentResult empty_offset;
	return VerifyLimitOffset(fetch_clause, empty_offset);
}

std::unique_ptr<SelectStatement> PEGTransformerFactory::TransformTableStatement(PEGTransformer &transformer,
                                                                           std::unique_ptr<BaseTableRef> base_table_name) {
	auto result = std::make_unique<SelectStatement>();
	auto node = std::make_unique<SelectNode>();
	node->select_list.push_back(std::make_unique<StarExpression>());
	node->from_table = std::move(base_table_name);
	result->node = std::move(node);
	return result;
}

std::unique_ptr<SelectStatement>
PEGTransformerFactory::TransformSimpleSelectParens(PEGTransformer &transformer,
                                                   std::unique_ptr<SelectStatement> simple_select) {
	return simple_select;
}

std::unique_ptr<SelectNode> PEGTransformerFactory::TransformSelectFromClause(PEGTransformer &transformer,
                                                                        std::unique_ptr<SelectNode> select_clause,
                                                                        std::optional<std::unique_ptr<TableRef>> from_clause) {
	if (from_clause) {
		select_clause->from_table = std::move(*from_clause);
	} else {
		select_clause->from_table = std::make_unique<EmptyTableRef>();
	}
	return select_clause;
}

std::unique_ptr<SelectNode>
PEGTransformerFactory::TransformFromSelectClause(PEGTransformer &transformer, std::unique_ptr<TableRef> from_clause,
                                                 std::optional<std::unique_ptr<SelectNode>> select_clause) {
	std::unique_ptr<SelectNode> result;
	if (!select_clause) {
		result = std::make_unique<SelectNode>();
		result->select_list.push_back(std::make_unique<StarExpression>());
	} else {
		result = std::move(*select_clause);
	}
	result->from_table = std::move(from_clause);
	return result;
}

std::vector<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformUsingKey(PEGTransformer &transformer,
                                         std::vector<std::unique_ptr<ParsedExpression>> target_list) {
	return target_list;
}

std::unique_ptr<SelectNode>
PEGTransformerFactory::TransformSelectClause(PEGTransformer &transformer, std::optional<DistinctClause> distinct_clause,
                                             std::optional<std::vector<std::unique_ptr<ParsedExpression>>> target_list,
                                             std::optional<std::unique_ptr<BaseTableRef>> select_into_clause) {
	auto result = std::make_unique<SelectNode>();
	if (distinct_clause && distinct_clause->is_distinct) {
		auto distinct_modifier = std::make_unique<DistinctModifier>();
		for (auto &distinct_on : distinct_clause->distinct_targets) {
			distinct_modifier->distinct_on_targets.push_back(distinct_on->Copy());
		}
		result->modifiers.push_back(std::move(distinct_modifier));
	}
	if (!target_list) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("SELECT clause without selection list"));
	}
	for (auto &expr_ptr : *target_list) {
		result->select_list.push_back(std::move(expr_ptr));
	}
	if (select_into_clause) {
		if (transformer.select_depth > 1 || transformer.select_into_target) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("SELECT ... INTO is not allowed here"),
			                CURSOR_POS((*select_into_clause)->query_location));
		}
		transformer.select_into_target = std::move(*select_into_clause);
	}
	return result;
}

std::vector<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformTargetList(PEGTransformer &transformer,
                                           std::vector<std::unique_ptr<ParsedExpression>> aliased_expression) {
	return aliased_expression;
}

std::vector<std::string> PEGTransformerFactory::TransformColumnAliases(PEGTransformer &transformer,
                                                             const std::vector<Identifier> &col_id_or_string) {
	return IdentifiersToStrings(col_id_or_string);
}

DistinctClause PEGTransformerFactory::TransformDistinctAll(PEGTransformer &transformer) {
	DistinctClause result;
	result.is_distinct = false;
	return result;
}

DistinctClause
PEGTransformerFactory::TransformDistinctOn(PEGTransformer &transformer,
                                           std::optional<std::vector<std::unique_ptr<ParsedExpression>>> distinct_on_targets) {
	DistinctClause result;
	result.is_distinct = true;
	if (distinct_on_targets) {
		result.distinct_targets = std::move(*distinct_on_targets);
	}
	return result;
}

std::vector<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformDistinctOnTargets(PEGTransformer &transformer,
                                                  std::vector<std::unique_ptr<ParsedExpression>> expression) {
	return expression;
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformTableSubquery(PEGTransformer &transformer,
                                                                   const std::optional<Identifier> &table_alias_colon,
                                                                   const std::optional<bool> &lateral,
                                                                   std::unique_ptr<TableRef> subquery_reference,
                                                                   const std::optional<TableAlias> &table_alias) {
	if (table_alias_colon && table_alias) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("Table reference ", subquery_reference->ToString(), " cannot have two aliases"));
	}
	if (table_alias_colon) {
		subquery_reference->alias = *table_alias_colon;
	}
	if (table_alias) {
		subquery_reference->alias = table_alias->name;
		subquery_reference->column_name_alias = table_alias->column_name_alias;
	}
	return subquery_reference;
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformBaseTableRef(PEGTransformer &transformer,
                                                                  const std::optional<Identifier> &table_alias_colon,
                                                                  std::unique_ptr<BaseTableRef> base_table_name,
                                                                  std::optional<std::unique_ptr<AtClause>> at_clause,
                                                                  const std::optional<TableAlias> &table_alias,
                                                                  std::optional<std::unique_ptr<AtClause>> at_clause_1,
                                                                  std::optional<std::unique_ptr<SampleOptions>> sample_clause) {
	if (table_alias_colon) {
		base_table_name->alias = *table_alias_colon;
	}
	if (at_clause) {
		base_table_name->at_clause = std::move(*at_clause);
	}
	if (table_alias && table_alias_colon) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("Table reference ", base_table_name->ToString(), " cannot have two aliases"));
	}
	if (table_alias) {
		base_table_name->alias = table_alias->name;
		base_table_name->column_name_alias = table_alias->column_name_alias;
	}
	if (at_clause_1) {
		if (base_table_name->at_clause) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Table reference ", base_table_name->ToString(), " cannot have two AT clauses"));
		}
		base_table_name->at_clause = std::move(*at_clause_1);
	}
	if (sample_clause) {
		base_table_name->sample = std::move(*sample_clause);
	}
	return std::move(base_table_name);
}

Identifier PEGTransformerFactory::TransformTableAliasColon(PEGTransformer &transformer,
                                                           const Identifier &col_id_or_string) {
	return col_id_or_string;
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformValuesRef(PEGTransformer &transformer,
                                                               const std::optional<Identifier> &table_alias_colon,
                                                               std::unique_ptr<SelectStatement> values_clause,
                                                               const std::optional<TableAlias> &table_alias) {
	if (table_alias_colon && table_alias) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Table reference cannot have two aliases"));
	}
	auto subquery_ref = std::make_unique<SubqueryRef>(std::move(values_clause));
	if (table_alias_colon) {
		subquery_ref->alias = *table_alias_colon;
	}
	if (table_alias) {
		subquery_ref->alias = table_alias->name;
		subquery_ref->column_name_alias = table_alias->column_name_alias;
	}
	return std::move(subquery_ref);
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformParensTableRef(PEGTransformer &transformer,
                                                                    const std::optional<Identifier> &table_alias_colon,
                                                                    std::unique_ptr<TableRef> table_ref,
                                                                    const std::optional<TableAlias> &table_alias,
                                                                    std::optional<std::unique_ptr<SampleOptions>> sample_clause) {
	if (table_alias_colon && table_alias) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("Table reference ", table_ref->ToString(), " cannot have two aliases"));
	}
	if (!table_alias_colon && !table_alias && !sample_clause) {
		return table_ref;
	}
	auto select_statement = std::make_unique<SelectStatement>();
	auto select_node = std::make_unique<SelectNode>();
	select_node->select_list.push_back(std::make_unique<StarExpression>());
	select_node->from_table = std::move(table_ref);
	select_statement->node = std::move(select_node);
	auto subquery = std::make_unique<SubqueryRef>(std::move(select_statement));
	if (table_alias_colon) {
		subquery->alias = *table_alias_colon;
	}
	if (table_alias) {
		subquery->alias = table_alias->name;
		subquery->column_name_alias = table_alias->column_name_alias;
	}
	if (sample_clause) {
		subquery->sample = std::move(*sample_clause);
	}
	return std::move(subquery);
}

std::vector<std::string> PEGTransformerFactory::TransformPivotGroupByList(PEGTransformer &transformer,
                                                                const std::vector<std::string> &optional_parens_name_list) {
	return optional_parens_name_list;
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformPivotHeader(PEGTransformer &transformer,
                                                                         std::unique_ptr<ParsedExpression> base_expression) {
	return base_expression;
}

PivotColumn PEGTransformerFactory::TransformUnpivotValueList(PEGTransformer &transformer,
                                                             const std::vector<std::string> &unpivot_header,
                                                             std::vector<PivotColumnEntry> unpivot_target_list) {
	PivotColumn result;
	result.unpivot_names = StringsToIdentifiers(unpivot_header);
	if (result.unpivot_names.size() != 1) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("UNPIVOT requires a single column name for the PIVOT IN clause"));
	}
	result.entries = std::move(unpivot_target_list);
	return result;
}

std::vector<PivotColumnEntry>
PEGTransformerFactory::TransformPivotTargetList(PEGTransformer &transformer,
                                                std::vector<std::unique_ptr<ParsedExpression>> target_list) {
	std::vector<PivotColumnEntry> result;
	for (auto &target : target_list) {
		PivotColumnEntry pivot_entry;
		pivot_entry.alias = target->GetAlias();
		bool transformed = TransformPivotInList(target, pivot_entry);
		if (!transformed || pivot_entry.values.empty()) {
			pivot_entry.expr = std::move(target);
		}
		result.push_back(std::move(pivot_entry));
	}
	return result;
}

std::vector<PivotColumnEntry>
PEGTransformerFactory::TransformUnpivotTargetList(PEGTransformer &transformer,
                                                  std::vector<std::unique_ptr<ParsedExpression>> target_list) {
	std::vector<PivotColumnEntry> result;
	for (auto &target : target_list) {
		PivotColumnEntry pivot_entry;
		pivot_entry.alias = target->GetAlias();
		pivot_entry.expr = std::move(target);
		result.push_back(std::move(pivot_entry));
	}
	return result;
}

std::unique_ptr<BaseTableRef> PEGTransformerFactory::TransformSchemaReservedTable(PEGTransformer &transformer,
                                                                             const Identifier &schema_qualification,
                                                                             const Identifier &reserved_table_name) {
	const auto description = TableDescription(QualifiedName({schema_qualification}, reserved_table_name));
	return std::make_unique<BaseTableRef>(description);
}

std::unique_ptr<BaseTableRef> PEGTransformerFactory::TransformCatalogReservedSchemaTable(
    PEGTransformer &transformer, const Identifier &catalog_qualification,
    const std::vector<Identifier> &reserved_schema_qualification, const Identifier &reserved_table_name) {
	std::vector<Identifier> qualification;
	qualification.push_back(catalog_qualification);
	for (auto &schema : reserved_schema_qualification) {
		qualification.push_back(schema);
	}
	const auto description = TableDescription(QualifiedName(std::move(qualification), reserved_table_name));
	return std::make_unique<BaseTableRef>(description);
}

QualifiedName PEGTransformerFactory::TransformQualifiedTableFunction(
    PEGTransformer &transformer, const std::optional<Identifier> &catalog_qualification,
    const std::optional<std::vector<Identifier>> &schema_qualification, const Identifier &table_function_name) {
	std::vector<Identifier> qualification;
	if (catalog_qualification) {
		qualification.push_back(*catalog_qualification);
	}
	if (schema_qualification) {
		for (auto &schema : *schema_qualification) {
			qualification.push_back(schema);
		}
	}
	return QualifiedName(std::move(qualification), table_function_name);
}

std::vector<FunctionArgument>
PEGTransformerFactory::TransformTableFunctionArguments(PEGTransformer &transformer,
                                                       std::optional<std::vector<FunctionArgument>> function_argument) {
	if (function_argument) {
		return std::move(*function_argument);
	}
	return {};
}

TableAlias PEGTransformerFactory::TransformTableAliasAs(PEGTransformer &transformer,
                                                        const QualifiedName &identifier_or_string_literal,
                                                        const std::optional<std::vector<std::string>> &column_aliases) {
	TableAlias result;
	result.name = identifier_or_string_literal.Name();
	if (column_aliases) {
		result.column_name_alias = StringsToIdentifiers(*column_aliases);
	}
	return result;
}

TableAlias PEGTransformerFactory::TransformTableAliasWithoutAs(PEGTransformer &transformer,
                                                               const Identifier &identifier,
                                                               const std::optional<std::vector<std::string>> &column_aliases) {
	TableAlias result;
	result.name = identifier;
	if (column_aliases) {
		result.column_name_alias = StringsToIdentifiers(*column_aliases);
	}
	return result;
}

std::unique_ptr<AtClause> PEGTransformerFactory::TransformAtClause(PEGTransformer &transformer,
                                                              std::unique_ptr<AtClause> at_specifier) {
	return at_specifier;
}

std::unique_ptr<AtClause> PEGTransformerFactory::TransformAtSpecifier(PEGTransformer &transformer, const std::string &at_unit,
                                                                 std::unique_ptr<ParsedExpression> expression) {
	return std::make_unique<AtClause>(Identifier(at_unit), std::move(expression));
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformJoinWithoutOnClause(PEGTransformer &transformer,
                                                                         const JoinPrefix &join_prefix,
                                                                         std::unique_ptr<TableRef> inner_table_ref) {
	auto result = std::make_unique<JoinRef>();
	result->ref_type = join_prefix.ref_type;
	result->type = join_prefix.join_type;
	result->right = std::move(inner_table_ref);
	return std::move(result);
}

JoinQualifier PEGTransformerFactory::TransformOnClause(PEGTransformer &transformer,
                                                       std::unique_ptr<ParsedExpression> expression) {
	JoinQualifier result;
	result.on_clause = std::move(expression);
	return result;
}

JoinQualifier PEGTransformerFactory::TransformUsingClause(PEGTransformer &transformer,
                                                          const std::vector<Identifier> &column_name) {
	JoinQualifier result;
	for (auto &col_identifier : column_name) {
		if (col_identifier.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Column identifier cannot be empty"));
		}
		result.using_columns.push_back(col_identifier);
	}
	return result;
}

JoinPrefix PEGTransformerFactory::TransformCrossJoinPrefix(PEGTransformer &transformer) {
	JoinPrefix result;
	result.ref_type = JoinRefType::CROSS;
	return result;
}

JoinPrefix PEGTransformerFactory::TransformNaturalJoinPrefix(PEGTransformer &transformer,
                                                             const std::optional<JoinType> &join_type) {
	JoinPrefix result;
	result.ref_type = JoinRefType::NATURAL;
	result.join_type = join_type.value_or(JoinType::INNER);
	return result;
}

JoinPrefix PEGTransformerFactory::TransformPositionalJoinPrefix(PEGTransformer &transformer) {
	JoinPrefix result;
	result.ref_type = JoinRefType::POSITIONAL;
	return result;
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformFromClause(PEGTransformer &transformer,
                                                                std::vector<std::unique_ptr<TableRef>> table_ref) {
	auto result_table_ref = std::move(table_ref[0]);
	if (table_ref.size() == 1) {
		return result_table_ref;
	}
	transformer.AddDepth(table_ref.size() - 1);
	for (idx_t i = 1; i < table_ref.size(); i++) {
		auto cross_product = std::make_unique<JoinRef>();
		cross_product->left = std::move(result_table_ref);
		cross_product->right = std::move(table_ref[i]);
		cross_product->ref_type = JoinRefType::CROSS;
		cross_product->is_implicit = true;
		result_table_ref = std::move(cross_product);
	}
	return result_table_ref;
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformWhereClause(PEGTransformer &transformer,
                                                                         std::unique_ptr<ParsedExpression> expression) {
	return expression;
}

GroupByNode PEGTransformerFactory::TransformGroupByClause(PEGTransformer &transformer,
                                                          GroupByNode group_by_expressions) {
	return group_by_expressions;
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformHavingClause(PEGTransformer &transformer,
                                                                          std::unique_ptr<ParsedExpression> expression) {
	return expression;
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformQualifyClause(PEGTransformer &transformer,
                                                                           std::unique_ptr<ParsedExpression> expression) {
	return expression;
}

std::unique_ptr<SampleOptions> PEGTransformerFactory::TransformSampleClause(PEGTransformer &transformer,
                                                                       std::unique_ptr<SampleOptions> sample_entry) {
	return sample_entry;
}

std::vector<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformWindowClause(PEGTransformer &transformer,
                                             std::vector<std::unique_ptr<ParsedExpression>> window_definition) {
	return window_definition;
}

static SampleMethod SampleMethodFromName(const Identifier &name) {
	const auto &method_name = name.GetIdentifierName();
	const auto method = magic_enum::enum_cast<SampleMethod>(method_name, magic_enum::case_insensitive);
	if (!method || *method == SampleMethod::INVALID) {
		std::vector<std::string> methods;
		for (const auto value : magic_enum::enum_values<SampleMethod>()) {
			if (value != SampleMethod::INVALID) {
				methods.emplace_back(magic_enum::enum_name(value));
			}
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
		                ERR_MSG("tablesample method ", method_name, " does not exist",
		                        StringUtil::CandidatesMessage(StringUtil::TopNJaroWinkler(methods, method_name),
		                                                      "Candidates")));
	}
	return *method;
}

SampleMethod PEGTransformerFactory::TransformSampleFunction(PEGTransformer &transformer, const Identifier &col_id) {
	return SampleMethodFromName(col_id);
}

std::pair<SampleMethod, optional_idx>
PEGTransformerFactory::TransformSampleProperties(PEGTransformer &transformer, const Identifier &col_id,
                                                 const std::optional<optional_idx> &sample_seed) {
	return std::make_pair(SampleMethodFromName(col_id), sample_seed ? *sample_seed : optional_idx());
}

optional_idx PEGTransformerFactory::TransformRepeatableSample(PEGTransformer &transformer,
                                                              const optional_idx &sample_seed) {
	return sample_seed;
}

optional_idx PEGTransformerFactory::TransformSampleSeed(PEGTransformer &transformer,
                                                        std::unique_ptr<ParsedExpression> number_literal) {
	auto &const_expr = number_literal->Cast<ConstantExpression>();
	return optional_idx(const_expr.GetLiteral().ToValue().GetValue<idx_t>());
}

std::unique_ptr<SampleOptions> PEGTransformerFactory::TransformSampleCount(PEGTransformer &transformer,
                                                                      std::unique_ptr<ParsedExpression> sample_value,
                                                                      const std::optional<bool> &sample_unit) {
	auto result = std::make_unique<SampleOptions>();
	if (sample_value->GetExpressionClass() != ExpressionClass::CONSTANT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Only constants are supported in sample clause currently"),
		                CURSOR_POS(sample_value->GetQueryLocation()));
	}
	auto &const_expr = sample_value->Cast<ConstantExpression>();
	auto sample_value_const = const_expr.GetLiteral().ToValue();
	if (!sample_unit) {
		result->sample_size = std::move(sample_value_const);
		result->method = SampleMethod::INVALID;
		return result;
	}
	SetSampleSize(*result, sample_value_const, *sample_unit);
	return result;
}

GroupByNode PEGTransformerFactory::TransformGroupByAll(PEGTransformer &transformer) {
	GroupByNode result;
	result.group_expressions.push_back(std::make_unique<StarExpression>());
	return result;
}

std::unique_ptr<TableRef>
PEGTransformerFactory::TransformSubqueryReference(PEGTransformer &transformer,
                                                  std::unique_ptr<SelectStatement> select_statement_internal) {
	return std::make_unique<SubqueryRef>(std::move(select_statement_internal));
}

OrderByNode PEGTransformerFactory::TransformOrderByExpression(PEGTransformer &transformer,
                                                              std::unique_ptr<ParsedExpression> expression,
                                                              const std::optional<OrderType> &desc_or_asc,
                                                              const std::optional<OrderByNullType> &nulls_first_or_last) {
	return OrderByNode(desc_or_asc.value_or(OrderType::ORDER_DEFAULT),
	                   nulls_first_or_last.value_or(OrderByNullType::ORDER_DEFAULT), std::move(expression));
}

std::vector<OrderByNode> PEGTransformerFactory::TransformOrderByClause(PEGTransformer &transformer,
                                                                  std::vector<OrderByNode> order_by_expressions) {
	return order_by_expressions;
}

std::vector<OrderByNode> PEGTransformerFactory::TransformOrderByExpressionList(PEGTransformer &transformer,
                                                                          std::vector<OrderByNode> order_by_expression) {
	return order_by_expression;
}

std::vector<OrderByNode> PEGTransformerFactory::TransformOrderByAll(PEGTransformer &transformer,
                                                               const std::optional<OrderType> &desc_or_asc,
                                                               const std::optional<OrderByNullType> &nulls_first_or_last) {
	std::vector<OrderByNode> result;
	auto star_expr = std::make_unique<StarExpression>();
	star_expr->IsColumnsMutable() = true;
	result.push_back(OrderByNode(desc_or_asc.value_or(OrderType::ORDER_DEFAULT),
	                             nulls_first_or_last.value_or(OrderByNullType::ORDER_DEFAULT), std::move(star_expr)));
	return result;
}

LimitPercentResult PEGTransformerFactory::TransformLimitClause(PEGTransformer &transformer,
                                                               LimitPercentResult limit_value) {
	return limit_value;
}

LimitPercentResult PEGTransformerFactory::TransformOffsetClause(PEGTransformer &transformer,
                                                                LimitPercentResult offset_value) {
	return offset_value;
}

LimitPercentResult PEGTransformerFactory::TransformOffsetValue(PEGTransformer &transformer,
                                                               std::unique_ptr<ParsedExpression> expression,
                                                               const bool &has_result) {
	LimitPercentResult result;
	result.expression = std::move(expression);
	return result;
}

LimitPercentResult PEGTransformerFactory::TransformLimitAll(PEGTransformer &transformer) {
	LimitPercentResult result;
	result.expression = ConstantExpression::Null();
	result.is_percent = false;
	return result;
}

LimitPercentResult PEGTransformerFactory::TransformLimitLiteralPercent(PEGTransformer &transformer,
                                                                       std::unique_ptr<ParsedExpression> number_literal) {
	LimitPercentResult result;
	result.expression = std::move(number_literal);
	result.is_percent = true;
	return result;
}

LimitPercentResult PEGTransformerFactory::TransformFetchValue(PEGTransformer &transformer,
                                                              std::unique_ptr<ParsedExpression> expression) {
	LimitPercentResult result;
	result.expression = std::move(expression);
	return result;
}

LimitPercentResult PEGTransformerFactory::TransformFetchClauseWithoutValue(PEGTransformer &transformer) {
	LimitPercentResult result;
	result.expression = ConstantExpression::Integer(1);
	return result;
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformColIdExpression(PEGTransformer &transformer,
                                                                             const Identifier &col_id,
                                                                             std::unique_ptr<ParsedExpression> expression) {
	expression->SetAlias(col_id);
	return expression;
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformExpressionAsCollabel(
    PEGTransformer &transformer, std::unique_ptr<ParsedExpression> expression, const Identifier &col_label_or_string) {
	expression->SetAlias(col_label_or_string);
	return expression;
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformExpressionOptIdentifier(
    PEGTransformer &transformer, std::unique_ptr<ParsedExpression> expression, const std::optional<Identifier> &identifier) {
	if (identifier) {
		expression->SetAlias(*identifier);
	}
	return expression;
}

std::unique_ptr<SelectStatement>
PEGTransformerFactory::TransformValuesClause(PEGTransformer &transformer,
                                             std::vector<std::vector<std::unique_ptr<ParsedExpression>>> values_expressions) {
	if (values_expressions.size() > 1) {
		const auto expected_size = values_expressions[0].size();
		for (idx_t i = 1; i < values_expressions.size(); i++) {
			if (values_expressions[i].size() != expected_size) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("VALUES lists must all be the same length, expected ", expected_size, " ",
				                        expected_size == 1 ? "entry" : "entries", " but found a list with ",
				                        values_expressions[i].size(), " ",
				                        values_expressions[i].size() == 1 ? "entry" : "entries"),
				                CURSOR_POS(values_expressions[i][0]->GetQueryLocation()));
			}
		}
	}
	auto result = std::make_unique<ExpressionListRef>();
	result->alias = "valueslist";
	result->values = std::move(values_expressions);

	auto select_node = std::make_unique<SelectNode>();
	select_node->from_table = std::move(result);
	select_node->select_list.push_back(std::make_unique<StarExpression>());
	auto select_statement = std::make_unique<SelectStatement>();
	select_statement->node = std::move(select_node);
	return select_statement;
}

std::vector<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformValuesExpressions(PEGTransformer &transformer,
                                                  std::vector<std::unique_ptr<ParsedExpression>> expression) {
	return expression;
}

} // namespace duckdb
