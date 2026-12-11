#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/parser/constraints/not_null_constraint.hpp"

namespace duckdb {

CreateTableInfo::CreateTableInfo() : CreateInfo(CatalogType::TABLE_ENTRY, Identifier::InvalidSchema()) {
}

CreateTableInfo::CreateTableInfo(QualifiedName qualified_name_p) : CreateInfo(CatalogType::TABLE_ENTRY) {
	SetQualifiedName(std::move(qualified_name_p));
}

CreateTableInfo::CreateTableInfo(SchemaCatalogEntry &schema, const Identifier &name_p)
    : CreateTableInfo(schema.GetQualifiedName(name_p)) {
}

unique_ptr<CreateInfo> CreateTableInfo::Copy() const {
	auto result = make_uniq<CreateTableInfo>(GetQualifiedName());
	CopyProperties(*result);
	result->columns = columns.Copy();
	for (auto &constraint : constraints) {
		result->constraints.push_back(constraint->Copy());
	}
	for (auto &partition : partition_keys) {
		result->partition_keys.push_back(partition->Copy());
	}
	for (auto &order : sort_keys) {
		result->sort_keys.push_back(order->Copy());
	}
	result->serial_columns = serial_columns;
	result->row_type_oid = row_type_oid;
	for (auto &option : options) {
		result->options.emplace(option.first, option.second->Copy());
	}
	if (query) {
		result->query = unique_ptr_cast<SQLStatement, SelectStatement>(query->Copy());
	}
	return std::move(result);
}

string CreateTableInfo::ExtraOptionsToString() const {
	const auto expression_sql = [](string *out, const unique_ptr<ParsedExpression> &expression) {
		absl::StrAppend(out, expression->ToString());
	};
	auto options_sql = absl::StrJoin(options, ",", [](string *out, const auto &entry) {
		absl::StrAppend(out, "'", entry.first, "'=", entry.second->ToString());
	});
	const bool partitioned = !partition_keys.empty();
	const bool sorted = !sort_keys.empty();
	const bool with_options = !options.empty();
	return absl::StrCat(partitioned ? " PARTITIONED BY (" : "", absl::StrJoin(partition_keys, ",", expression_sql),
	                    partitioned ? ")" : "", sorted ? " SORTED BY (" : "",
	                    absl::StrJoin(sort_keys, ",", expression_sql), sorted ? ")" : "", with_options ? " WITH (" : "",
	                    options_sql, with_options ? ")" : "");
}

string CreateTableInfo::ToString() const {
	auto ret = GetCreatePrefix("TABLE");
	if (query) {
		absl::StrAppend(&ret, QualifiedNameToString(), TableCatalogEntry::ColumnNamesToSQL(columns),
		                ExtraOptionsToString(), " AS ", query->ToString());
	} else {
		absl::StrAppend(&ret, QualifiedNameToString(), TableCatalogEntry::ColumnsToSQL(columns, constraints),
		                ExtraOptionsToString(), ";");
	}
	return ret;
}

} // namespace duckdb
