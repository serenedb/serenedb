#include "iresearch/parser/parsed_data/create_database_info.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

CreateDatabaseInfo::CreateDatabaseInfo() : CreateInfo(CatalogType::DATABASE_ENTRY, Identifier::InvalidSchema()) {
}

unique_ptr<CreateInfo> CreateDatabaseInfo::Copy() const {
	auto result = make_uniq<CreateDatabaseInfo>();
	CopyProperties(*result);
	result->options = options;
	result->settings = settings;
	result->connection_limit = connection_limit;
	result->allow_connections = allow_connections;
	result->owner = owner;
	return std::move(result);
}

string CreateDatabaseInfo::ToString() const {
	vector<string> options_sql;
	options_sql.reserve(options.size());
	for (auto &option : options) {
		options_sql.push_back(absl::StrCat(absl::AsciiStrToUpper(option.first), " = ", option.second.ToSQLString()));
	}
	absl::c_sort(options_sql);
	const bool has_limit = connection_limit != -1;
	const bool has_options = !options.empty();
	auto result = GetCreatePrefix("DATABASE");
	absl::StrAppend(&result, SQLIdentifier::ToString(GetQualifiedName().Name()), owner.empty() ? "" : " OWNER ",
	                owner.empty() ? string() : SQLIdentifier::ToString(owner),
	                allow_connections ? "" : " ALLOW_CONNECTIONS FALSE", has_limit ? " CONNECTION LIMIT " : "",
	                has_limit ? absl::StrCat(connection_limit) : string(), has_options ? " WITH (" : "",
	                absl::StrJoin(options_sql, ", "), has_options ? ")" : "", ";");
	return result;
}

} // namespace duckdb
