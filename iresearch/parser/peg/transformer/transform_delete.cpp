////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/delete_statement.hpp"
#include "iresearch/parser/statement/truncate_statement.hpp"
#include "iresearch/parser/query_node/delete_query_node.hpp"

namespace duckdb {

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformDeleteStatement(
    PEGTransformer &transformer, std::optional<CommonTableExpressionMap> with_clause,
    std::unique_ptr<BaseTableRef> target_opt_alias, std::optional<std::vector<std::unique_ptr<TableRef>>> delete_using_clause,
    std::optional<std::unique_ptr<ParsedExpression>> where_clause,
    std::optional<std::vector<std::unique_ptr<ParsedExpression>>> returning_clause) {
	auto result = std::make_unique<DeleteStatement>();
	auto &node = *result->node;
	if (with_clause && !with_clause->map.empty()) {
		node.cte_map = std::move(*with_clause);
	}
	node.table = std::move(target_opt_alias);
	if (delete_using_clause) {
		node.using_clauses = std::move(*delete_using_clause);
	}
	if (where_clause) {
		node.condition = std::move(*where_clause);
	}
	if (returning_clause) {
		node.returning_list = std::move(*returning_clause);
	}
	return std::move(result);
}

std::unique_ptr<BaseTableRef> PEGTransformerFactory::TransformTargetOptAlias(PEGTransformer &transformer,
                                                                        std::unique_ptr<BaseTableRef> base_table_name,
                                                                        const std::optional<Identifier> &target_alias) {
	if (target_alias && !target_alias->empty()) {
		base_table_name->alias = Identifier(*target_alias);
	}
	return base_table_name;
}

Identifier PEGTransformerFactory::TransformTargetAlias(PEGTransformer &transformer, const bool &has_result,
                                                       const Identifier &col_id) {
	return col_id;
}

std::vector<std::unique_ptr<TableRef>> PEGTransformerFactory::TransformDeleteUsingClause(PEGTransformer &transformer,
                                                                               std::vector<std::unique_ptr<TableRef>> table_ref) {
	return table_ref;
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformTruncateStatement(
  PEGTransformer& transformer, const bool& table_keyword,
  std::vector<std::unique_ptr<BaseTableRef>> tables,
  const std::optional<bool>& restart_identity,
  const std::optional<bool>& cascade) {
  auto statement = std::make_unique<TruncateStatement>();
  statement->tables.reserve(tables.size());
  for (const auto& table : tables) {
    statement->tables.push_back(table->GetQualifiedName());
  }
  statement->restart_identity = restart_identity.value_or(false);
  statement->cascade = cascade.value_or(false);
  return statement;
}

std::unique_ptr<BaseTableRef> PEGTransformerFactory::TransformTruncateTarget(PEGTransformer &transformer,
                                                                        const std::optional<bool> &truncate_only,
                                                                        std::unique_ptr<BaseTableRef> base_table_name,
                                                                        const std::optional<bool> &truncate_star) {
	return base_table_name;
}

bool PEGTransformerFactory::TransformTruncateOnly(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformTruncateStar(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformTruncateRestart(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformTruncateContinue(PEGTransformer &transformer) {
	return false;
}

} // namespace duckdb
