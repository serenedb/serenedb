#include "iresearch/parser/parsed_data/parse_info.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/enums/catalog_type.hpp"
#include <magic_enum/magic_enum.hpp>
#include "iresearch/parser/role_spec.hpp"

namespace duckdb {

std::string_view ParseInfo::TypeToString(CatalogType type) {
	switch (type) {
	case CatalogType::TABLE_ENTRY:
		return "TABLE";
	case CatalogType::SCALAR_FUNCTION_ENTRY:
		return "FUNCTION";
	case CatalogType::INDEX_ENTRY:
		return "INDEX";
	case CatalogType::SCHEMA_ENTRY:
		return "SCHEMA";
	case CatalogType::TYPE_ENTRY:
		return "TYPE";
	case CatalogType::VIEW_ENTRY:
		return "VIEW";
	case CatalogType::SEQUENCE_ENTRY:
		return "SEQUENCE";
	case CatalogType::MACRO_ENTRY:
		return "MACRO";
	case CatalogType::TABLE_MACRO_ENTRY:
		return "MACRO TABLE";
	case CatalogType::SECRET_ENTRY:
		return "SECRET";
	case CatalogType::TRIGGER_ENTRY:
		return "TRIGGER";
	case CatalogType::JOB_ENTRY:
		return "JOB";
	case CatalogType::DATABASE_ENTRY:
		return "DATABASE";
	case CatalogType::ROLE_ENTRY:
		return "ROLE";
	case CatalogType::TOKENIZER_ENTRY:
		return "TEXT SEARCH DICTIONARY";
	case CatalogType::FOREIGN_SERVER_ENTRY:
		return "SERVER";
	case CatalogType::TABLESPACE_ENTRY:
		return "TABLESPACE";
	case CatalogType::SUBSCRIPTION_ENTRY:
		return "SUBSCRIPTION";
	case CatalogType::FOREIGN_DATA_WRAPPER_ENTRY:
		return "FOREIGN DATA WRAPPER";
	case CatalogType::PROPERTY_GRAPH_ENTRY:
		return "PROPERTY GRAPH";
	default:
		throw InternalException("ParseInfo::TypeToString for CatalogType with type: %s not implemented",
		                        magic_enum::enum_name(type));
	}
}

std::string_view ParseInfo::RoutineKeyword(bool include_functions, bool include_procedures) {
	return !include_procedures ? "FUNCTION" : !include_functions ? "PROCEDURE" : "ROUTINE";
}

std::string RoleSpec::ToString() const {
	if (type != RoleSpecType::NAME) {
		return std::string(magic_enum::enum_name(type));
	}
	if (IsPublic()) {
		return "PUBLIC";
	}
	auto &text = name.GetIdentifierName();
	const bool keyword = absl::EqualsIgnoreCase(text, "public") || absl::EqualsIgnoreCase(text, "current_user") ||
	                     absl::EqualsIgnoreCase(text, "session_user") || absl::EqualsIgnoreCase(text, "current_role");
	return keyword ? SQLQuotedIdentifier::ToString(name) : SQLIdentifier::ToString(name);
}

std::string RoleSpec::ToString(const std::vector<RoleSpec> &roles) {
	return absl::StrJoin(roles, ", ", ToStringFormatter());
}

std::string RenderOptionList(const case_insensitive_map_t<std::unique_ptr<ParsedExpression>> &parsed_options,
                        const irs::containers::NodeHashMap<std::string, Value> &options) {
	if (parsed_options.empty() && options.empty()) {
		return {};
	}
	auto parsed = absl::StrJoin(parsed_options, ", ", [](std::string *out, const auto &opt) {
		absl::StrAppend(out, SQLIdentifier::ToString(opt.first), " ", opt.second->ToString());
	});
	auto bound = absl::StrJoin(options, ", ", [](std::string *out, const auto &opt) {
		absl::StrAppend(out, SQLIdentifier::ToString(opt.first), " ", opt.second.ToSQLString());
	});
	return absl::StrCat(" (", parsed, parsed_options.empty() || options.empty() ? "" : ", ", bound, ")");
}

std::string RenderSubscriptionOptions(const case_insensitive_map_t<Value> &options) {
	std::vector<std::string> items;
	items.reserve(options.size());
	for (auto &option : options) {
		items.push_back(absl::StrCat(option.first, " = ", option.second.ToSQLString()));
	}
	absl::c_sort(items);
	return absl::StrCat("(", absl::StrJoin(items, ", "), ")");
}

} // namespace duckdb
