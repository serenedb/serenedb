#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include "iresearch/parser/tableref/showref.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"

namespace duckdb {

std::unique_ptr<SelectStatement> PEGTransformerFactory::TransformDescribeStatement(PEGTransformer &transformer,
                                                                              std::unique_ptr<QueryNode> child) {
	auto select_statement = std::make_unique<SelectStatement>();
	select_statement->node = std::move(child);
	return select_statement;
}

// Wrap a ShowRef as the query "SELECT * FROM <showref>".
static std::unique_ptr<QueryNode> WrapShowRef(std::unique_ptr<ShowRef> showref) {
	auto select_node = std::make_unique<SelectNode>();
	select_node->select_list.push_back(std::make_unique<StarExpression>());
	select_node->from_table = std::move(showref);
	return std::move(select_node);
}

// Configure `showref` as the "list all tables" form (bare SHOW/DESCRIBE and SHOW ALL TABLES). The
// __show_tables_expanded name is recognized by the binder (see bind_showref.cpp).
static void SetShowAllTables(ShowRef &showref) {
	showref.SetTableName("__show_tables_expanded");
	showref.show_type = ShowType::SHOW_SPECIAL;
}

static std::unique_ptr<QueryNode> BuildDescribeSelect(ShowType show_type, std::unique_ptr<SelectStatement> select_statement) {
	auto showref = std::make_unique<ShowRef>();
	showref->show_type = show_type;
	showref->query = std::move(select_statement->node);
	return WrapShowRef(std::move(showref));
}

std::unique_ptr<QueryNode>
PEGTransformerFactory::TransformDescribeSelect(PEGTransformer &transformer, const ShowType &describe_or_summarize,
                                               std::unique_ptr<SelectStatement> select_statement_internal) {
	return BuildDescribeSelect(describe_or_summarize, std::move(select_statement_internal));
}

std::unique_ptr<QueryNode> PEGTransformerFactory::TransformShowTables(PEGTransformer &transformer,
                                                                 const ShowType &show_or_describe,
                                                                 const QualifiedName &qualified_name) {
	if (qualified_name.Name().empty()) {
		throw ParserException("Empty schema name not supported");
	}
	auto showref = std::make_unique<ShowRef>();
	showref->show_type = ShowType::SHOW_FROM;
	if (!IsInvalidCatalog(qualified_name.Catalog())) {
		throw ParserException("Expected \"SHOW TABLES FROM database\", \"SHOW TABLES FROM schema\", or "
		                      "\"SHOW TABLES FROM database.schema\"");
	}
	if (IsInvalidSchema(qualified_name.Schema())) {
		showref->SetSchemaName(qualified_name.Name());
	} else {
		showref->SetCatalogName(qualified_name.Schema());
		showref->SetSchemaName(qualified_name.Name());
	}
	return WrapShowRef(std::move(showref));
}

std::unique_ptr<QueryNode> PEGTransformerFactory::TransformShowAllTables(PEGTransformer &transformer,
                                                                    const ShowType &show_or_describe) {
	auto showref = std::make_unique<ShowRef>();
	SetShowAllTables(*showref);
	return WrapShowRef(std::move(showref));
}

// SHOW ALL -> SELECT name, setting, short_desc AS description FROM pg_settings
std::unique_ptr<QueryNode> PEGTransformerFactory::TransformShowAllSettings(PEGTransformer &transformer,
                                                                      const ShowType &show_or_describe) {
	auto result = std::make_unique<SelectNode>();
	result->select_list.emplace_back(std::make_unique<ColumnRefExpression>("name"));
	result->select_list.emplace_back(std::make_unique<ColumnRefExpression>("setting"));
	auto desc_col = std::make_unique<ColumnRefExpression>("short_desc");
	desc_col->SetAlias("description");
	result->select_list.emplace_back(std::move(desc_col));
	auto tableref = std::make_unique<BaseTableRef>();
	tableref->SetTable("pg_settings");
	result->from_table = std::move(tableref);
	return std::move(result);
}

// The special MySQL-inherited forms - "[SHOW|DESCRIBE] DATABASES|SCHEMAS|TABLES|VARIABLES" - which the binder
// dispatches to a dedicated pragma. Returns true (and configures `showref`) if `relation` is one of them.
static bool TrySetSpecialShowForm(ShowRef &showref, const BaseTableRef &relation) {
	if (!IsInvalidSchema(relation.GetQualifiedName().Schema())) {
		// A qualified name is never a special form.
		return false;
	}

	auto name = absl::AsciiStrToLower(relation.Table().GetIdentifierName());
	if (name != "databases" && name != "tables" && name != "schemas" && name != "variables") {
		return false;
	}

	showref.SetTableName(Identifier(absl::StrCat("\"", name, "\"")));
	showref.show_type = ShowType::SHOW_SPECIAL;
	return true;
}

// Describe the columns of `relation` by binding it as "SELECT * FROM <relation>".
static void SetDescribeQuery(ShowRef &showref, std::unique_ptr<BaseTableRef> relation) {
	auto query = std::make_unique<SelectNode>();
	query->select_list.push_back(std::make_unique<StarExpression>());
	query->from_table = std::move(relation);
	showref.query = std::move(query);
}

// True when nothing follows the keyword (bare "SHOW" / "DESCRIBE" / "SUMMARIZE").
static bool HasNoTarget(const DescribeTarget &target) {
	return !target.is_table_name && !target.table_ref;
}

static std::unique_ptr<ShowRef> BuildShowByName(ShowType show_type, std::optional<DescribeTarget> show_target) {
	auto showref = std::make_unique<ShowRef>();
	showref->show_type = show_type;

	if (!show_target || HasNoTarget(*show_target)) {
		// Bare "SHOW" lists all tables.
		SetShowAllTables(*showref);
		return showref;
	}

	auto target = std::move(*show_target);
	if (TrySetSpecialShowForm(*showref, *target.table_ref)) {
		// "SHOW DATABASES" and friends.
		return showref;
	}

	showref->SetTableName(target.table_ref->Table());
	return showref;
}

//! Build the ShowRef for "DESCRIBE <target>" / "SUMMARIZE <target>", which always describe a relation or query.
static std::unique_ptr<ShowRef> BuildDescribeByName(ShowType show_type, std::optional<DescribeTarget> describe_target) {
	auto showref = std::make_unique<ShowRef>();
	showref->show_type = show_type;

	if (!describe_target || HasNoTarget(*describe_target)) {
		// Bare "DESCRIBE" lists all tables; "SUMMARIZE" requires a target.
		if (show_type == ShowType::SUMMARY) {
			throw ParserException("Expected table name with SUMMARIZE");
		}
		SetShowAllTables(*showref);
		return showref;
	}

	auto target = std::move(*describe_target);
	if (target.is_table_name) {
		auto relation = std::make_unique<BaseTableRef>();
		relation->SetTable(target.table_name);
		SetDescribeQuery(*showref, std::move(relation));
		return showref;
	}

	if (TrySetSpecialShowForm(*showref, *target.table_ref)) {
		// "DESCRIBE DATABASES" and friends.
		return showref;
	}

	// Describe the (possibly qualified) relation's columns via a query.
	SetDescribeQuery(*showref, std::move(target.table_ref));
	return showref;
}

std::unique_ptr<QueryNode> PEGTransformerFactory::TransformShowByName(PEGTransformer &transformer, const ShowType &show_rule,
                                                                 std::optional<DescribeTarget> show_target) {
	return WrapShowRef(BuildShowByName(show_rule, std::move(show_target)));
}

std::unique_ptr<QueryNode> PEGTransformerFactory::TransformDescribeByName(PEGTransformer &transformer,
                                                                     const ShowType &describe_or_summarize,
                                                                     std::optional<DescribeTarget> describe_target) {
	return WrapShowRef(BuildDescribeByName(describe_or_summarize, std::move(describe_target)));
}

DescribeTarget PEGTransformerFactory::TransformShowSettingName(PEGTransformer &transformer,
                                                               const Identifier &setting_name) {
	DescribeTarget result;
	auto table_ref = std::make_unique<BaseTableRef>();
	table_ref->SetTable(setting_name);
	result.table_ref = std::move(table_ref);
	return result;
}

DescribeTarget PEGTransformerFactory::TransformDescribeBaseTableName(PEGTransformer &transformer,
                                                                     std::unique_ptr<BaseTableRef> base_table_name) {
	DescribeTarget result;
	result.table_ref = std::move(base_table_name);
	return result;
}

// ShowAliasedSetting <- ShowRule ShowSettingAlias
// ShowSettingAlias  <- ('TRANSACTION' 'ISOLATION' 'LEVEL') / ('SESSION' 'AUTHORIZATION') / ('TIME' 'ZONE')
std::unique_ptr<QueryNode> PEGTransformerFactory::TransformShowAliasedSetting(PEGTransformer &transformer,
                                                                         ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto &alias_list = list_pr.Child<ListParseResult>(1);
	auto &choice_pr = alias_list.Child<ChoiceParseResult>(0);
	auto &alts = choice_pr.GetResult().Cast<ListParseResult>();
	auto &first_kw = alts.Child<KeywordParseResult>(0).keyword;

	// PG-compat: PG-canonical GUC names. transaction_isolation / session_authorization are lowercase
	// in PG; timezone is the rare CamelCase outlier (TimeZone). Drivers compare the
	// result column header case-sensitively, so emit the canonical case verbatim.
	std::string setting_name;
	if (absl::EqualsIgnoreCase(first_kw, "TRANSACTION")) {
		setting_name = "transaction_isolation";
	} else if (absl::EqualsIgnoreCase(first_kw, "SESSION")) {
		setting_name = "session_authorization";
	} else {
		setting_name = "TimeZone";
	}

	auto result = std::make_unique<SelectNode>();
	std::vector<std::unique_ptr<ParsedExpression>> args;
	args.push_back(ConstantExpression::String(setting_name));
	auto func_expr = std::make_unique<FunctionExpression>("current_setting", std::move(args));
	func_expr->SetAlias(Identifier(setting_name));
	result->select_list.push_back(std::move(func_expr));
	result->from_table = std::make_unique<EmptyTableRef>();
	return std::move(result);
}

DescribeTarget PEGTransformerFactory::TransformDescribeStringLiteral(PEGTransformer &transformer,
                                                                     const std::string &string_literal) {
	if (string_literal.empty()) {
		throw ParserException("Expected a table name, but got an empty string");
	}
	DescribeTarget result;
	result.is_table_name = true;
	result.table_name = Identifier(string_literal);
	return result;
}

ShowType PEGTransformerFactory::TransformSummarizeRule(PEGTransformer &transformer) {
	return ShowType::SUMMARY;
}

ShowType PEGTransformerFactory::TransformSummarize(PEGTransformer &transformer, const ShowType &summarize_rule) {
	return summarize_rule;
}

ShowType PEGTransformerFactory::TransformShowRule(PEGTransformer &transformer) {
	return ShowType::SHOW;
}

ShowType PEGTransformerFactory::TransformDescribeLongRule(PEGTransformer &transformer) {
	return ShowType::DESCRIBE;
}

ShowType PEGTransformerFactory::TransformDescRule(PEGTransformer &transformer) {
	return ShowType::DESCRIBE;
}

} // namespace duckdb
