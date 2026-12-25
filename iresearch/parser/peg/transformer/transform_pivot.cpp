#include <absl/strings/str_cat.h>

#include "iresearch/parser/peg/ast/unpivot_name_values.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/common/types/uuid.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"

namespace duckdb {

void PEGTransformerFactory::AddPivotEntries(PEGTransformer &transformer, TableRef &source,
                                           std::vector<PivotColumn> &columns, bool has_parameters) {
	for (auto &col : columns) {
		if (!col.pivot_enum.empty() || !col.entries.empty()) {
			continue;
		}
		if (col.pivot_expressions.size() != 1) {
			throw InternalException("PIVOT statement with multiple names in pivot entry!?");
		}
		auto entry = std::make_unique<CreatePivotEntry>();
		entry->enum_name = absl::StrCat("__pivot_enum_", UUID::ToString(UUID::GenerateRandomUUID()));
		col.pivot_enum = Identifier(entry->enum_name);
		entry->base = std::make_unique<SelectNode>();
		transformer.ExtractCTEsRecursive(entry->base->cte_map);
		if (!col.subquery) {
			entry->base->from_table = source.Copy();
		}
		entry->column = col.pivot_expressions[0]->Copy();
		entry->subquery = std::move(col.subquery);
		entry->has_parameters = has_parameters;
		transformer.pivot_entries.push_back(std::move(entry));
	}
}

std::vector<PivotColumn> PEGTransformerFactory::TransformPivotOn(PEGTransformer &transformer,
                                                            std::vector<PivotColumn> pivot_column_list) {
	return pivot_column_list;
}

std::vector<PivotColumn> PEGTransformerFactory::TransformPivotColumnList(PEGTransformer &transformer,
                                                                    std::vector<PivotColumn> pivot_column_entry) {
	for (auto &col : pivot_column_entry) {
		// Re-wrap multiple pivot expressions into a single row() only when IN entries are
		// scalar (size 1). For tuple IN entries the unpacked expressions must stay separate
		// so that each value maps to its corresponding pivot expression.
		if (col.pivot_expressions.size() > 1) {
			bool has_tuple_entries = false;
			for (auto &entry : col.entries) {
				if (entry.values.size() > 1) {
					has_tuple_entries = true;
					break;
				}
			}
			if (!has_tuple_entries) {
				auto row_function = std::make_unique<FunctionExpression>("row", std::move(col.pivot_expressions));
				col.pivot_expressions.push_back(std::move(row_function));
			}
		}
		for (auto &expr : col.pivot_expressions) {
			if (expr->IsScalar()) {
				throw ParserException(expr->GetQueryLocation(), "Cannot pivot on constant value \"%s\"",
				                      expr->ToString());
			}
			if (expr->HasSubquery()) {
				throw ParserException(expr->GetQueryLocation(), "Cannot pivot on subquery \"%s\"", expr->ToString());
			}
		}
	}
	return pivot_column_entry;
}

PivotColumn PEGTransformerFactory::TransformPivotColumnSubquery(PEGTransformer &transformer,
                                                                std::unique_ptr<ParsedExpression> base_expression,
                                                                std::unique_ptr<SelectStatement> select_statement_internal) {
	PivotColumn result;
	result.pivot_expressions.push_back(std::move(base_expression));
	result.subquery = std::move(select_statement_internal->node);
	return result;
}

PivotColumn PEGTransformerFactory::TransformPivotColumnExpression(PEGTransformer &transformer,
                                                                  std::unique_ptr<ParsedExpression> expression) {
	PivotColumn result;
	result.pivot_expressions.push_back(std::move(expression));
	return result;
}

std::unique_ptr<SelectStatement> PEGTransformerFactory::TransformPivotStatement(PEGTransformer &transformer,
                                                                                ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	const auto known_parameters = transformer.ParamCount();
	auto source = transformer.Transform<std::unique_ptr<TableRef>>(list_pr.GetChild(1));
	const bool has_parameters = transformer.ParamCount() > known_parameters;
	std::vector<PivotColumn> columns;
	transformer.TransformOptional(list_pr, 2, columns);
	std::vector<std::unique_ptr<ParsedExpression>> aggregates;
	transformer.TransformOptional(list_pr, 3, aggregates);
	std::vector<Identifier> groups;
	transformer.TransformOptional(list_pr, 4, groups);
	if (columns.empty() && aggregates.empty() && groups.empty()) {
		throw ParserException("PIVOT requires an ON, USING or GROUP BY clause");
	}
	auto select_node = std::make_unique<SelectNode>();
	if (columns.empty()) {
		select_node->from_table = std::move(source);
		if (!groups.empty()) {
			GroupingSet set;
			for (idx_t gr = 0; gr < groups.size(); gr++) {
				auto colref = std::make_unique<ColumnRefExpression>(groups[gr]);
				select_node->select_list.push_back(colref->Copy());
				select_node->groups.group_expressions.push_back(std::move(colref));
				set.insert(ProjectionIndex(gr));
			}
			select_node->groups.grouping_sets.push_back(std::move(set));
		}
		for (auto &col : aggregates) {
			select_node->select_list.push_back(std::move(col));
		}
		auto result = std::make_unique<SelectStatement>();
		result->node = std::move(select_node);
		return result;
	}
	AddPivotEntries(transformer, *source, columns, has_parameters);

	select_node->select_list.push_back(std::make_unique<StarExpression>());
	auto pivot_ref = std::make_unique<PivotRef>();
	pivot_ref->source = std::move(source);
	if (aggregates.empty()) {
		std::vector<std::unique_ptr<ParsedExpression>> children;
		aggregates.push_back(std::make_unique<FunctionExpression>("count_star", std::move(children)));
	}
	pivot_ref->aggregates = std::move(aggregates);
	pivot_ref->groups = std::move(groups);
	pivot_ref->pivots = std::move(columns);
	select_node->from_table = std::move(pivot_ref);
	auto result = std::make_unique<SelectStatement>();
	result->node = std::move(select_node);
	return result;
}

std::vector<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformPivotUsing(PEGTransformer &transformer,
                                           std::vector<std::unique_ptr<ParsedExpression>> target_list) {
	return target_list;
}

std::vector<std::string> PEGTransformerFactory::TransformUnpivotHeaderSingle(PEGTransformer &transformer,
                                                                   const Identifier &col_id_or_string) {
	std::vector<std::string> result;
	result.push_back(col_id_or_string.GetIdentifierName());
	return result;
}

std::vector<std::string> PEGTransformerFactory::TransformUnpivotHeaderList(PEGTransformer &transformer,
                                                                 const std::vector<Identifier> &col_id_or_string) {
	return IdentifiersToStrings(col_id_or_string);
}

std::vector<std::string> PEGTransformerFactory::TransformParenthesizedNameList(PEGTransformer &transformer,
                                                                     const std::vector<Identifier> &col_id_or_string) {
	return IdentifiersToStrings(col_id_or_string);
}

std::vector<std::string> PEGTransformerFactory::TransformBareNameList(PEGTransformer &transformer,
                                                            const std::vector<Identifier> &col_id_or_string) {
	return IdentifiersToStrings(col_id_or_string);
}

bool PEGTransformerFactory::TransformIncludeNulls(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformExcludeNulls(PEGTransformer &transformer) {
	return false;
}

std::unique_ptr<SelectStatement>
PEGTransformerFactory::TransformUnpivotStatement(PEGTransformer &transformer, std::unique_ptr<TableRef> table_ref,
                                                 std::vector<std::unique_ptr<ParsedExpression>> target_list,
                                                 std::optional<UnpivotNameValues> into_name_values) {
	auto pivot_ref = std::make_unique<PivotRef>();
	pivot_ref->source = std::move(table_ref);
	PivotColumn column;
	if (into_name_values) {
		column = std::move(into_name_values->column);
		pivot_ref->unpivot_names = std::move(into_name_values->unpivot_names);
	} else {
		column.unpivot_names.push_back("name");
		pivot_ref->unpivot_names.push_back("value");
	}
	for (auto &expr : target_list) {
		PivotColumnEntry entry;
		entry.alias = expr->GetAlias();
		entry.expr = std::move(expr);
		column.entries.push_back(std::move(entry));
	}
	pivot_ref->pivots.push_back(std::move(column));
	auto select_node = std::make_unique<SelectNode>();
	select_node->from_table = std::move(pivot_ref);
	select_node->select_list.push_back(std::make_unique<StarExpression>());
	auto result = std::make_unique<SelectStatement>();
	result->node = std::move(select_node);
	return result;
}

UnpivotNameValues PEGTransformerFactory::TransformIntoNameValues(PEGTransformer &transformer,
                                                                 const Identifier &col_id_or_string,
                                                                 const std::vector<std::string> &optional_parens_name_list) {
	UnpivotNameValues result;
	PivotColumn column;
	column.unpivot_names.push_back(Identifier(col_id_or_string));
	result.column = std::move(column);
	result.unpivot_names = StringsToIdentifiers(optional_parens_name_list);
	return result;
}
} // namespace duckdb
