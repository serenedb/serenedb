#include "iresearch/parser/parsed_data/alter_schema_info.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/keyword_helper.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// AlterSchemaInfo
//===--------------------------------------------------------------------===//
AlterSchemaInfo::AlterSchemaInfo(AlterSchemaType alter_schema_type)
    : AlterInfo(AlterType::ALTER_SCHEMA), alter_schema_type(alter_schema_type) {
}

AlterSchemaInfo::AlterSchemaInfo(AlterSchemaType alter_schema_type, const AlterEntryData &data)
    : AlterInfo(AlterType::ALTER_SCHEMA, data.qualified_name, data.if_not_found), alter_schema_type(alter_schema_type) {
}

AlterSchemaInfo::~AlterSchemaInfo() {
}

CatalogType AlterSchemaInfo::GetCatalogType() const {
	return CatalogType::SCHEMA_ENTRY;
}

const Identifier &AlterSchemaInfo::SchemaCatalog() const {
	return GetQualifiedName().Catalog();
}

vector<Identifier> AlterSchemaInfo::SchemaPath() const {
	auto &path = GetQualifiedName().Path();
	// skip the catalog (if any) and the empty trailing name
	idx_t start = path.size() >= 3 ? 1 : 0;
	vector<Identifier> result;
	for (idx_t i = start; i + 1 < path.size(); i++) {
		result.push_back(path[i]);
	}
	return result;
}

string AlterSchemaInfo::QualifiedSchemaToString() const {
	string result = "ALTER SCHEMA ";
	if (if_not_found == OnEntryNotFound::RETURN_NULL) {
		result += "IF EXISTS ";
	}
	auto &path = GetQualifiedName().Path();
	for (idx_t i = 0; i + 1 < path.size(); i++) {
		absl::StrAppend(&result, i > 0 ? "." : "", SQLIdentifier::ToString(path[i]));
	}
	return result;
}

//===--------------------------------------------------------------------===//
// SetSchemaOptionsInfo
//===--------------------------------------------------------------------===//
SetSchemaOptionsInfo::SetSchemaOptionsInfo() : AlterSchemaInfo(AlterSchemaType::SET_SCHEMA_OPTIONS) {
}

SetSchemaOptionsInfo::SetSchemaOptionsInfo(const AlterEntryData &data,
                                           case_insensitive_map_t<unique_ptr<ParsedExpression>> options)
    : AlterSchemaInfo(AlterSchemaType::SET_SCHEMA_OPTIONS, data), options(std::move(options)) {
}

SetSchemaOptionsInfo::~SetSchemaOptionsInfo() {
}

unique_ptr<AlterInfo> SetSchemaOptionsInfo::Copy() const {
	case_insensitive_map_t<unique_ptr<ParsedExpression>> options_copy;
	for (auto &option : options) {
		options_copy.emplace(option.first, option.second->Copy());
	}
	return make_uniq<SetSchemaOptionsInfo>(GetAlterEntryData(), std::move(options_copy));
}

string SetSchemaOptionsInfo::ToString() const {
	auto result = QualifiedSchemaToString();
	result += " SET (";
	std::string_view separator;
	for (auto &entry : options) {
		absl::StrAppend(&result, separator, SQLString::ToString(entry.first), "=", entry.second->ToString());
		separator = ", ";
	}
	result += ")";
	return result;
}

//===--------------------------------------------------------------------===//
// ResetSchemaOptionsInfo
//===--------------------------------------------------------------------===//
ResetSchemaOptionsInfo::ResetSchemaOptionsInfo() : AlterSchemaInfo(AlterSchemaType::RESET_SCHEMA_OPTIONS) {
}

ResetSchemaOptionsInfo::ResetSchemaOptionsInfo(const AlterEntryData &data, identifier_set_t options)
    : AlterSchemaInfo(AlterSchemaType::RESET_SCHEMA_OPTIONS, data), options(std::move(options)) {
}

ResetSchemaOptionsInfo::~ResetSchemaOptionsInfo() {
}

unique_ptr<AlterInfo> ResetSchemaOptionsInfo::Copy() const {
	return make_uniq<ResetSchemaOptionsInfo>(GetAlterEntryData(), options);
}

string ResetSchemaOptionsInfo::ToString() const {
	auto result = QualifiedSchemaToString();
	result += " RESET (";
	std::string_view separator;
	for (auto &entry : options) {
		absl::StrAppend(&result, separator, SQLString::ToString(entry.GetIdentifierName()));
		separator = ", ";
	}
	result += ")";
	return result;
}

string RenameSchemaInfo::ToString() const {
	auto result = QualifiedSchemaToString();
	absl::StrAppend(&result, " RENAME TO ", SQLIdentifier::ToString(new_name), ";");
	return result;
}

} // namespace duckdb
