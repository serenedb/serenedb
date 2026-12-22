#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/constraints/not_null_constraint.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

CreateTableInfo::CreateTableInfo() : CreateInfo(CatalogType::TABLE_ENTRY, Identifier::InvalidSchema()) {
}

CreateTableInfo::CreateTableInfo(QualifiedName qualified_name_p) : CreateInfo(CatalogType::TABLE_ENTRY) {
	SetQualifiedName(std::move(qualified_name_p));
}

CreateTableInfo::CreateTableInfo(SchemaCatalogEntry &schema, const Identifier &name_p)
    : CreateTableInfo(schema.GetQualifiedName(name_p)) {
}

std::unique_ptr<CreateInfo> CreateTableInfo::Copy() const {
	auto result = std::make_unique<CreateTableInfo>(GetQualifiedName());
	CopyProperties(*result);
	result->columns = columns.Copy();
	for (auto &constraint : constraints) {
		result->constraints.push_back(constraint->Copy());
	}
	for (auto &partition : partition_keys) {
		result->partition_keys.push_back(partition->Copy());
	}
	for (auto &order : sort_keys) {
		result->sort_keys.emplace_back(order.type, order.null_order, order.expression->Copy());
	}
	result->serial_columns = serial_columns;
	result->row_type_oid = row_type_oid;
	for (auto &option : options) {
		result->options.emplace(option.first, option.second->Copy());
	}
	if (query) {
		result->query = irs::utils::downCast<SelectStatement>(query->Copy());
	}
	return std::move(result);
}

std::string CreateTableInfo::ExtraOptionsToString() const {
	auto options_sql = absl::StrJoin(options, ",", [](std::string *out, const auto &entry) {
		absl::StrAppend(out, "'", entry.first, "'=", entry.second->ToString());
	});
	const bool partitioned = !partition_keys.empty();
	const bool sorted = !sort_keys.empty();
	const bool with_options = !options.empty();
	return absl::StrCat(partitioned ? " PARTITIONED BY (" : "", absl::StrJoin(partition_keys, ",", ToStringFormatter()),
	                    partitioned ? ")" : "", sorted ? " SORTED BY (" : "",
	                    absl::StrJoin(sort_keys, ", ", ToStringFormatter()), sorted ? ")" : "",
	                    with_options ? " WITH (" : "", options_sql, with_options ? ")" : "");
}

std::string CreateTableInfo::ToString() const {
	if (query) {
		return absl::StrCat(GetCreatePrefix("TABLE"), QualifiedNameToString(),
		                    TableCatalogEntry::ColumnNamesToSQL(columns), ExtraOptionsToString(), " AS ",
		                    query->ToString());
	}
	const auto statement = [&](const ColumnList &printed) {
		return absl::StrCat(GetCreatePrefix("TABLE"), QualifiedNameToString(),
		                    TableCatalogEntry::ColumnsToSQL(printed, constraints), ExtraOptionsToString(), ";");
	};
	if (serial_columns.empty()) {
		return statement(columns);
	}
	auto printed = columns.Copy();
	for (auto &name : serial_columns) {
		auto &column = printed.GetColumnMutable(name);
		const auto serial = [&] -> std::string_view {
			switch (column.Type().id()) {
			case LogicalTypeId::SMALLINT:
				return "smallserial";
			case LogicalTypeId::BIGINT:
				return "bigserial";
			default:
				return "serial";
			}
		}();
		column.SetType(LogicalType::UNBOUND(std::make_unique<TypeExpression>(Identifier(serial), std::vector<std::unique_ptr<ParsedExpression>>())));
	}
	return statement(printed);
}

} // namespace duckdb
