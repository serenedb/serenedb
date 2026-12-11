#include "iresearch/parser/parsed_data/create_role_info.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/types/value.hpp"

namespace duckdb {

CreateRoleInfo::CreateRoleInfo() : CreateInfo(CatalogType::ROLE_ENTRY, Identifier::InvalidSchema()) {
}

unique_ptr<CreateInfo> CreateRoleInfo::Copy() const {
	auto result = make_uniq<CreateRoleInfo>();
	CopyProperties(*result);
	result->options = options;
	result->conn_limit = conn_limit;
	result->valid_until = valid_until;
	result->password = password;
	result->member_of = member_of;
	result->config = config;
	result->in_roles = in_roles;
	result->role_members = role_members;
	result->admin_members = admin_members;
	return std::move(result);
}

string CreateRoleInfo::ToString() const {
	auto result = absl::StrCat("CREATE ROLE ", SQLIdentifier::ToString(GetQualifiedName().Name()), " WITH",
	                           RoleOptionsToSQL(options, ~options));
	if (conn_limit != -1) {
		absl::StrAppend(&result, " CONNECTION LIMIT ", conn_limit);
	}
	if (valid_until != 0) {
		absl::StrAppend(&result, " VALID UNTIL ",
		                SQLString::ToString(Value::TIMESTAMPTZ(timestamp_tz_t(valid_until)).ToString()));
	}
	if (!password.empty()) {
		absl::StrAppend(&result, " PASSWORD ", SQLString::ToString(password));
	}
	auto members = [&](std::string_view clause, const vector<RoleSpec> &roles) {
		if (!roles.empty()) {
			absl::StrAppend(&result, clause, RoleSpec::ToString(roles));
		}
	};
	members(" IN ROLE ", in_roles);
	members(" ROLE ", role_members);
	members(" ADMIN ", admin_members);
	result += ";";
	return result;
}

} // namespace duckdb
