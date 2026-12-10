#include "iresearch/parser/parsed_data/create_database_info.hpp"

#include <algorithm>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/string_util.hpp"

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
	string result = GetCreatePrefix("DATABASE") + SQLIdentifier::ToString(GetQualifiedName().Name());
	if (!owner.empty()) {
		result += " OWNER " + SQLIdentifier::ToString(owner);
	}
	if (!allow_connections) {
		result += " ALLOW_CONNECTIONS FALSE";
	}
	if (connection_limit != -1) {
		result += " CONNECTION LIMIT " + std::to_string(connection_limit);
	}
	if (!options.empty()) {
		vector<string> options_sql;
		for (auto &option : options) {
			options_sql.push_back(StringUtil::Upper(option.first) + " = " + option.second.ToSQLString());
		}
		std::sort(options_sql.begin(), options_sql.end());
		result += " WITH (" + StringUtil::Join(options_sql, ", ") + ")";
	}
	return result + ";";
}

} // namespace duckdb
