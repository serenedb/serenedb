#include "iresearch/parser/parsed_data/create_view_info.hpp"
#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

CreateViewInfo::CreateViewInfo() : CreateInfo(CatalogType::VIEW_ENTRY, Identifier::InvalidSchema()) {
}
CreateViewInfo::CreateViewInfo(const QualifiedName &view_name)
    : CreateInfo(CatalogType::VIEW_ENTRY, view_name.Schema(), view_name.Catalog()) {
	SetViewName(view_name.Name());
}

CreateViewInfo::CreateViewInfo(SchemaCatalogEntry &schema, const Identifier &view_name)
    : CreateViewInfo(schema.GetQualifiedName(view_name)) {
}

std::string CreateViewInfo::OptionsToString() const {
	std::vector<std::string> rendered;
	rendered.reserve(options.size() + 1);
	if (security_invoker) {
		rendered.emplace_back("security_invoker = true");
	}
	for (const auto &[name, value] : options) {
		const bool is_bare = value->GetExpressionClass() == ExpressionClass::CONSTANT &&
		                     value->Cast<ConstantExpression>().GetLiteral().IsNull();
		rendered.push_back(absl::StrCat(SQLIdentifier::ToString(name), is_bare ? "" : " = ",
		                                is_bare ? std::string() : value->ToString()));
	}
	absl::c_sort(rendered);
	return absl::StrJoin(rendered, ", ");
}

std::string CreateViewInfo::ToString() const {
	auto columns = absl::StrJoin(aliases, ", ", SQLIdentifierFormatter());
	const bool has_aliases = !aliases.empty();
	const bool deferred = binding_mode == CreateViewBindingMode::SKIP_BINDING;
	const auto view_options = OptionsToString();
	const bool has_options = deferred || !view_options.empty();
	auto result = GetCreatePrefix(security_type == ViewSecurityType::SECURE_VIEW ? "SECURE VIEW" : "VIEW");
	absl::StrAppend(&result, QualifiedNameToString(), has_aliases ? " (" : "", columns, has_aliases ? ")" : "",
	                has_options ? " WITH (" : "", deferred ? "DEFER_BINDING" : "",
	                deferred && !view_options.empty() ? ", " : "", view_options, has_options ? ")" : "", " AS ",
	                query->ToString(), ";");
	return result;
}

std::unique_ptr<CreateInfo> CreateViewInfo::Copy() const {
	auto result = std::make_unique<CreateViewInfo>(GetQualifiedName());
	CopyProperties(*result);
	result->aliases = aliases;
	result->types = types;
	result->names = names;
	result->column_comments_map = column_comments_map;
	result->binding_mode = binding_mode;
	result->security_type = security_type;
	result->security_invoker = security_invoker;
	for (const auto &[name, value] : options) {
		result->options.emplace(name, value->Copy());
	}
	result->rule_oid = rule_oid;
	result->row_type_oid = row_type_oid;
	result->column_acls = column_acls;
	result->immutable_indexes = immutable_indexes;
	result->query = irs::utils::downCast<SelectStatement>(query->Copy());
	return std::move(result);
}

std::unique_ptr<AlterInfo> CreateViewInfo::GetAlterInfo() const {
	return std::make_unique<ReplaceDefinitionInfo>(Copy());
}

std::unique_ptr<SelectStatement> CreateViewInfo::ParseSelect(Parser &parser, std::string_view sql) {
	parser.ParseQuery(sql);
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
		throw BinderException(
		    "Failed to create view from SQL string - \"%s\" - statement did not contain a single SELECT statement",
		    sql);
	}
	D_ASSERT(parser.statements.size() == 1 && parser.statements[0]->type == StatementType::SELECT_STATEMENT);
	return irs::utils::downCast<SelectStatement>(std::move(parser.statements[0]));
}

std::unique_ptr<CreateViewInfo> CreateViewInfo::FromSelect(Parser &parser, std::unique_ptr<CreateViewInfo> info) {
	D_ASSERT(info);
	D_ASSERT(!info->GetViewName().empty());
	D_ASSERT(!info->sql.empty());
	D_ASSERT(!info->query);

	info->query = ParseSelect(parser, info->sql);
	return info;
}

} // namespace duckdb
