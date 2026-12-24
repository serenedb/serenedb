#include "iresearch/parser/peg/ast/insert_values.hpp"
#include "iresearch/parser/peg/ast/on_conflict_expression_target.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformInsertStatement(
  PEGTransformer& transformer,
  std::optional<CommonTableExpressionMap> with_clause,
  const std::optional<OnConflictAction>& or_action,
  std::unique_ptr<BaseTableRef> insert_target,
  const std::optional<InsertColumnOrder>& by_name_or_position,
  const std::optional<std::vector<std::string>>& insert_column_list,
  const std::optional<bool>& overriding_clause, InsertValues insert_values,
  std::optional<std::unique_ptr<OnConflictInfo>> on_conflict_clause,
  std::optional<std::vector<std::unique_ptr<ParsedExpression>>>
    returning_clause) {
  if (insert_column_list && insert_values.default_values) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("You can not provide both a column list and DEFAULT VALUES, "
              "please remove one of the two"));
  }
  if (overriding_clause && insert_values.default_values) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("OVERRIDING SYSTEM|USER VALUE can not be combined with DEFAULT "
              "VALUES, please remove one of the two"));
  }
  const auto action = or_action.value_or(OnConflictAction::THROW);
  if (on_conflict_clause && action != OnConflictAction::THROW) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("You can not provide both OR REPLACE|IGNORE and an ON CONFLICT "
              "clause, please remove the first if you want to have more "
              "granular control"));
  }
  auto result = std::make_unique<InsertStatement>();
  auto& node = *result->node;
  if (with_clause) {
    node.cte_map = std::move(*with_clause);
  }
  node.qualified_name = insert_target->GetQualifiedName();
  node.alias = insert_target->alias;
  node.column_order =
    by_name_or_position.value_or(InsertColumnOrder::INSERT_BY_POSITION);
  if (insert_column_list) {
    node.columns = StringsToIdentifiers(*insert_column_list);
  }
  node.default_values = insert_values.default_values;
  node.select_statement = std::move(insert_values.select_statement);
  if (on_conflict_clause) {
    node.on_conflict_info = std::move(*on_conflict_clause);
  } else if (action != OnConflictAction::THROW) {
    node.on_conflict_info = std::make_unique<OnConflictInfo>();
    node.on_conflict_info->action_type = action;
  }
  if (returning_clause) {
    node.returning_list = std::move(*returning_clause);
  }
  return result;
}

bool PEGTransformerFactory::TransformOverridingSystem(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformOverridingUser(PEGTransformer &transformer) {
	return false;
}

OnConflictAction PEGTransformerFactory::TransformInsertOrReplace(PEGTransformer &transformer) {
	return OnConflictAction::REPLACE;
}

OnConflictAction PEGTransformerFactory::TransformInsertOrIgnore(PEGTransformer &transformer) {
	return OnConflictAction::NOTHING;
}

std::unique_ptr<BaseTableRef> PEGTransformerFactory::TransformInsertTarget(PEGTransformer &transformer,
                                                                      std::unique_ptr<BaseTableRef> base_table_name,
                                                                      const std::optional<Identifier> &insert_alias) {
	if (insert_alias) {
		base_table_name->alias = *insert_alias;
	}
	return base_table_name;
}

Identifier PEGTransformerFactory::TransformInsertAlias(PEGTransformer &transformer, const Identifier &identifier) {
	return identifier;
}

std::unique_ptr<OnConflictInfo>
PEGTransformerFactory::TransformOnConflictClause(PEGTransformer &transformer,
                                                 std::optional<OnConflictExpressionTarget> on_conflict_target,
                                                 std::unique_ptr<OnConflictInfo> on_conflict_action) {
	if (on_conflict_target) {
		on_conflict_action->indexed_columns = on_conflict_target->indexed_columns;
		if (on_conflict_target->where_clause) {
			on_conflict_action->condition = std::move(on_conflict_target->where_clause);
		}
	}
	return on_conflict_action;
}

OnConflictExpressionTarget
PEGTransformerFactory::TransformOnConflictExpressionTarget(PEGTransformer &transformer,
                                                           const std::vector<std::string> &column_id_list,
                                                           std::optional<std::unique_ptr<ParsedExpression>> where_clause) {
	OnConflictExpressionTarget result;
	result.indexed_columns = StringsToIdentifiers(column_id_list);
	if (where_clause) {
		result.where_clause = std::move(*where_clause);
	}
	return result;
}

OnConflictExpressionTarget PEGTransformerFactory::TransformOnConflictIndexTarget(PEGTransformer &transformer,
                                                                                 const Identifier &constraint_name) {
	throw NotImplementedException("ON CONSTRAINT conflict target is not supported yet");
}

std::unique_ptr<OnConflictInfo>
PEGTransformerFactory::TransformOnConflictUpdate(PEGTransformer &transformer,
                                                 std::unique_ptr<UpdateSetInfo> update_set_clause,
                                                 std::optional<std::unique_ptr<ParsedExpression>> where_clause) {
	auto result = std::make_unique<OnConflictInfo>();
	result->action_type = OnConflictAction::UPDATE;
	result->set_info = std::move(update_set_clause);
	if (where_clause) {
		result->set_info->condition = std::move(*where_clause);
	}
	return result;
}

std::unique_ptr<OnConflictInfo> PEGTransformerFactory::TransformOnConflictNothing(PEGTransformer &transformer) {
	auto result = std::make_unique<OnConflictInfo>();
	result->action_type = OnConflictAction::NOTHING;
	return result;
}

InsertValues PEGTransformerFactory::TransformSelectInsertValues(PEGTransformer &transformer,
                                                                std::unique_ptr<SelectStatement> select_statement_internal) {
	InsertValues result;
	result.select_statement = std::move(select_statement_internal);
	return result;
}

InsertValues PEGTransformerFactory::TransformDefaultValues(PEGTransformer &transformer) {
	InsertValues result;
	result.default_values = true;
	return result;
}

InsertColumnOrder PEGTransformerFactory::TransformInsertByName(PEGTransformer &transformer) {
	return InsertColumnOrder::INSERT_BY_NAME;
}

InsertColumnOrder PEGTransformerFactory::TransformInsertByPosition(PEGTransformer &transformer) {
	return InsertColumnOrder::INSERT_BY_POSITION;
}

std::vector<std::string> PEGTransformerFactory::TransformInsertColumnList(PEGTransformer &transformer,
                                                                const std::vector<std::string> &column_list) {
	return column_list;
}

std::vector<std::string> PEGTransformerFactory::TransformColumnList(PEGTransformer &transformer,
                                                          const std::vector<Identifier> &col_id) {
	return IdentifiersToStrings(col_id);
}

std::vector<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformReturningClause(PEGTransformer &transformer,
                                                std::vector<std::unique_ptr<ParsedExpression>> target_list) {
	return target_list;
}

} // namespace duckdb
