#include "iresearch/parser/parsed_data/create_role_info.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/types/value.hpp"

namespace duckdb {

CreateRoleInfo::CreateRoleInfo() : CreateInfo(CatalogType::ROLE_ENTRY, Identifier::InvalidSchema()) {
}

std::unique_ptr<CreateInfo> CreateRoleInfo::Copy() const {
	auto result = std::make_unique<CreateRoleInfo>();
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

std::string CreateRoleInfo::ToString() const {
	const bool has_limit = conn_limit != -1;
	const bool has_valid_until = valid_until != 0;
	const bool has_password = !password.empty();
	return absl::StrCat(
	    "CREATE ROLE ", SQLIdentifier::ToString(GetQualifiedName().Name()), " WITH",
	    RoleOptionsToSQL(options, ~options),
	    has_limit ? " CONNECTION LIMIT " : "", has_limit ? absl::StrCat(conn_limit) : std::string(),
	    has_valid_until ? " VALID UNTIL " : "",
	    has_valid_until ? SQLString::ToString(Value::TIMESTAMPTZ(timestamp_tz_t(valid_until)).ToString()) : std::string(),
	    has_password ? " PASSWORD " : "", has_password ? SQLString::ToString(password) : std::string(),
	    in_roles.empty() ? "" : " IN ROLE ", RoleSpec::ToString(in_roles), role_members.empty() ? "" : " ROLE ",
	    RoleSpec::ToString(role_members), admin_members.empty() ? "" : " ADMIN ", RoleSpec::ToString(admin_members),
	    ";");
}

} // namespace duckdb
