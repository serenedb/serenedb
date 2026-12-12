#include "iresearch/parser/parsed_data/create_view_info.hpp"
#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/statement/create_statement.hpp"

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

string CreateViewInfo::ToString() const {
	auto columns = absl::StrJoin(aliases, ", ", SQLIdentifierFormatter());
	const bool has_aliases = !aliases.empty();
	const auto with_options = [&] -> std::string_view {
		if (binding_mode == CreateViewBindingMode::SKIP_BINDING) {
			return security_invoker ? " WITH (DEFER_BINDING, security_invoker = true)" : " WITH (DEFER_BINDING)";
		}
		return security_invoker ? " WITH (security_invoker = true)" : "";
	}();
	auto result = GetCreatePrefix(security_type == ViewSecurityType::SECURE_VIEW ? "SECURE VIEW" : "VIEW");
	absl::StrAppend(&result, QualifiedNameToString(), has_aliases ? " (" : "", columns, has_aliases ? ")" : "",
	                with_options, " AS ", query->ToString(), ";");
	return result;
}

unique_ptr<CreateInfo> CreateViewInfo::Copy() const {
	auto result = make_uniq<CreateViewInfo>(GetQualifiedName());
	CopyProperties(*result);
	result->aliases = aliases;
	result->types = types;
	result->names = names;
	result->column_comments_map = column_comments_map;
	result->binding_mode = binding_mode;
	result->security_type = security_type;
	result->security_invoker = security_invoker;
	result->rule_oid = rule_oid;
	result->row_type_oid = row_type_oid;
	result->column_acls = column_acls;
	result->immutable_indexes = immutable_indexes;
	result->query = unique_ptr_cast<SQLStatement, SelectStatement>(query->Copy());
	return std::move(result);
}

unique_ptr<AlterInfo> CreateViewInfo::GetAlterInfo() const {
	return make_uniq_base<AlterInfo, ReplaceDefinitionInfo>(Copy());
}

unique_ptr<SelectStatement> CreateViewInfo::ParseSelect(Parser &parser, std::string_view sql) {
	parser.ParseQuery(sql);
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
		throw BinderException(
		    "Failed to create view from SQL string - \"%s\" - statement did not contain a single SELECT statement",
		    sql);
	}
	D_ASSERT(parser.statements.size() == 1 && parser.statements[0]->type == StatementType::SELECT_STATEMENT);
	return unique_ptr_cast<SQLStatement, SelectStatement>(std::move(parser.statements[0]));
}

unique_ptr<CreateViewInfo> CreateViewInfo::FromSelect(Parser &parser, unique_ptr<CreateViewInfo> info) {
	D_ASSERT(info);
	D_ASSERT(!info->GetViewName().empty());
	D_ASSERT(!info->sql.empty());
	D_ASSERT(!info->query);

	info->query = ParseSelect(parser, info->sql);
	return info;
}

vector<Value> CreateViewInfo::GetColumnCommentsList() const {
	if (column_comments_map.empty()) {
		return vector<Value>();
	}
	if (names.empty()) {
		throw InternalException(
		    "Attempting to serialize column comments using the legacy format, but view is not bound");
	}
	vector<Value> result;
	result.resize(names.size());
	for (auto &entry : column_comments_map) {
		auto it = absl::c_find_if(names, [&](const Identifier &n) { return entry.first == n; });
		if (it == names.end()) {
			throw InternalException("While serializing comments for view %s - did not find column %s in list of names",
			                        GetViewName(), entry.first);
		}
		result[NumericCast<idx_t>(it - names.begin())] = entry.second;
	}
	return result;
}

CreateViewInfo::CreateViewInfo(vector<Identifier> names_p, vector<Value> comments,
                               identifier_map_t<Value> column_comments_p)
    : CreateInfo(CatalogType::VIEW_ENTRY, Identifier::InvalidSchema()), names(std::move(names_p)),
      column_comments_map(std::move(column_comments_p)) {
	if (comments.empty()) {
		return;
	}
	if (!column_comments_map.empty()) {
		throw SerializationException("Either column_comments or column_comments_map should be provided, not both");
	}
	for (idx_t i = 0; i < comments.size(); i++) {
		if (comments[i].IsNull()) {
			continue;
		}
		column_comments_map[names[i]] = std::move(comments[i]);
	}
}

} // namespace duckdb
