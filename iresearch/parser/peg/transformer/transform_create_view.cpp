#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/parsed_data/create_view_info.hpp"
#include "iresearch/parser/query_node/recursive_cte_node.hpp"
#include "iresearch/parser/query_node/set_operation_node.hpp"

#include <absl/strings/match.h>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
std::unique_ptr<QueryNode> PEGTransformerFactory::ToRecursiveCTE(std::unique_ptr<QueryNode> node, const Identifier &name,
                                                            std::vector<Identifier> &aliases,
                                                            std::vector<std::unique_ptr<ParsedExpression>> &key_targets) {
	if (node->type != QueryNodeType::SET_OPERATION_NODE) {
		return node;
	}

	auto &set_node = node->Cast<SetOperationNode>();

	if (set_node.setop_type != SetOperationType::UNION) {
		return node;
	}

	if (set_node.children.size() < 2) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Expected at least two children to set operation node in recursive CTE"));
	}

	auto recursive_node = std::make_unique<RecursiveCTENode>();
	recursive_node->cte_map = std::move(set_node.cte_map);
	recursive_node->ctename = name;
	recursive_node->aliases = aliases;

	auto owned_set_node = irs::utils::downCast<SetOperationNode>(std::move(node));
	recursive_node->union_all = owned_set_node->setop_all;

	for (auto &modifier : owned_set_node->modifiers) {
		if (modifier->type == ResultModifierType::LIMIT_MODIFIER) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("LIMIT or OFFSET in a recursive query is not allowed"));
		}
		if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("ORDER BY in a recursive query is not allowed"));
		}
	}
	if (owned_set_node->children.size() == 2) {
		recursive_node->left = std::move(owned_set_node->children[0]);
		recursive_node->right = std::move(owned_set_node->children[1]);
	} else {
		// N-ary flattened node: split into binary (left = all but last, right = last)
		// This matches the left-recursive binary tree structure from the grammar
		recursive_node->right = std::move(owned_set_node->children.back());
		owned_set_node->children.pop_back();
		if (owned_set_node->children.size() == 1) {
			recursive_node->left = std::move(owned_set_node->children[0]);
		} else {
			recursive_node->left = std::move(owned_set_node);
		}
	}
	for (auto &key : key_targets) {
		recursive_node->key_targets.emplace_back(key->Copy());
	}

	return std::move(recursive_node);
}

void PEGTransformerFactory::WrapRecursiveView(std::unique_ptr<CreateViewInfo> &info, std::unique_ptr<QueryNode> inner_node) {
	auto outer_select = std::make_unique<SelectNode>();

	auto cte_info = std::make_unique<CommonTableExpressionInfo>();
	cte_info->aliases = info->aliases;

	cte_info->query_node = std::move(inner_node);

	outer_select->cte_map.map.insert(info->GetViewName(), std::move(cte_info));

	for (const auto &column : info->aliases) {
		outer_select->select_list.push_back(std::make_unique<ColumnRefExpression>(column));
	}

	auto table_description = TableDescription(
	    QualifiedName(info->GetQualifiedName().Catalog(), info->GetQualifiedName().Schema(), info->GetViewName()));
	outer_select->from_table = std::make_unique<BaseTableRef>(table_description);

	auto outer_select_statement = std::make_unique<SelectStatement>();
	outer_select_statement->node = std::move(outer_select);
	info->query = std::move(outer_select_statement);
}

void PEGTransformerFactory::ConvertToRecursiveView(std::unique_ptr<CreateViewInfo> &info, std::unique_ptr<QueryNode> &node) {
	std::vector<std::unique_ptr<ParsedExpression>> empty_key_targets;
	auto result_node = ToRecursiveCTE(std::move(node), info->GetViewName(), info->aliases, empty_key_targets);
	WrapRecursiveView(info, std::move(result_node));
}

std::unique_ptr<CreateStatement>
PEGTransformerFactory::TransformCreateViewStmt(PEGTransformer &transformer, const std::optional<bool> &create_secure,
                                               const std::optional<bool> &create_recursive,
                                               const std::optional<bool> &if_not_exists, const QualifiedName &qualified_name,
                                               const std::optional<std::vector<std::string>> &insert_column_list,
                                               std::optional<case_insensitive_map_t<std::unique_ptr<ParsedExpression>>> with_list,
                                               std::unique_ptr<SelectStatement> select_statement_internal) {
	auto result = std::make_unique<CreateStatement>();
	auto info = std::make_unique<CreateViewInfo>();
	info->on_conflict = if_not_exists ? OnCreateConflict::IGNORE_ON_CONFLICT : OnCreateConflict::ERROR_ON_CONFLICT;
	info->SetQualifiedName(qualified_name);
	if (create_secure) {
		info->security_type = ViewSecurityType::SECURE_VIEW;
	}
	if (insert_column_list) {
		info->aliases = StringsToIdentifiers(*insert_column_list);
	}
	// A view runs with the owner's rights (definer) by default, matching
	// PostgreSQL; WITH (security_invoker=true) switches it to the caller's rights.
	if (with_list) {
		for (auto &option_entry : *with_list) {
			if (absl::EqualsIgnoreCase(option_entry.first, "security_invoker")) {
				auto &argument = *option_entry.second;
				std::string value;
				if (argument.GetExpressionClass() == ExpressionClass::CONSTANT) {
					auto &literal = argument.Cast<ConstantExpression>().GetLiteral();
					int64_t number;
					value = literal.IsNull() ? "true" : literal.TryGetInt64(number) ? std::to_string(number) : literal.text;
				} else if (argument.GetExpressionClass() == ExpressionClass::COLUMN_REF &&
				           !argument.Cast<ColumnRefExpression>().IsQualified()) {
					value = argument.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName();
				}
				if (!TryCastStringBool(value.data(), value.size(), info->security_invoker, false)) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
					                ERR_MSG("invalid value for boolean option \"security_invoker\": ",
					                        value.empty() ? argument.ToString() : value));
				}
				continue;
			}
			if (!absl::EqualsIgnoreCase(option_entry.first, "defer_binding")) {
				THROW_SQL_ERROR(
				    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				    ERR_MSG("Only DEFER_BINDING and SECURITY_INVOKER are currently supported as options for CREATE VIEW"));
			}
			if (option_entry.second->GetExpressionClass() != ExpressionClass::CONSTANT) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Defer binding option must be a constant value"));
			}
			auto &literal = option_entry.second->Cast<ConstantExpression>().GetLiteral();
			if (literal.IsNull()) {
				info->binding_mode = CreateViewBindingMode::SKIP_BINDING;
			} else if (literal.kind != LiteralKind::BOOLEAN) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Defer binding option must be a boolean"));
			} else if (BooleanValue::Get(literal.ToValue())) {
				info->binding_mode = CreateViewBindingMode::SKIP_BINDING;
			}
		}
	}
	if (create_recursive) {
		ConvertToRecursiveView(info, select_statement_internal->node);
	} else {
		info->query = std::move(select_statement_internal);
	}
	transformer.PivotEntryCheck("view");
	result->info = std::move(info);
	return result;
}

bool PEGTransformerFactory::TransformCreateRecursive(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformCreateSecure(PEGTransformer &transformer) {
	return true;
}

} // namespace duckdb
