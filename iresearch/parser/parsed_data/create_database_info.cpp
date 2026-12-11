#include "iresearch/parser/parsed_data/create_database_info.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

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
	auto result = GetCreatePrefix("DATABASE");
	result += SQLIdentifier::ToString(GetQualifiedName().Name());
	if (!owner.empty()) {
		absl::StrAppend(&result, " OWNER ", SQLIdentifier::ToString(owner));
	}
	if (!allow_connections) {
		result += " ALLOW_CONNECTIONS FALSE";
	}
	if (connection_limit != -1) {
		absl::StrAppend(&result, " CONNECTION LIMIT ", connection_limit);
	}
	if (!options.empty()) {
		vector<string> options_sql;
		for (auto &option : options) {
			options_sql.push_back(absl::StrCat(StringUtil::Upper(option.first), " = ", option.second.ToSQLString()));
		}
		absl::c_sort(options_sql);
		absl::StrAppend(&result, " WITH (", absl::StrJoin(options_sql, ", "), ")");
	}
	result += ";";
	return result;
}

} // namespace duckdb
