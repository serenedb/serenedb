//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/create_role_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/role_graph.hpp"
#include "iresearch/parser/role_spec.hpp"
#include "iresearch/parser/parsed_data/create_info.hpp"

namespace duckdb {

struct CreateRoleInfo : public CreateInfo {
	CreateRoleInfo();

	RoleOption options = RoleOption::None;
	int32_t conn_limit = -1;
	int64_t valid_until = 0;
	std::string password;
	std::vector<Membership> member_of;
	std::vector<std::string> config;
	std::vector<RoleSpec> in_roles;
	std::vector<RoleSpec> role_members;
	std::vector<RoleSpec> admin_members;

public:
	DUCKDB_API void Serialize(Serializer &serializer) const override;
	DUCKDB_API static std::unique_ptr<CreateInfo> Deserialize(Deserializer &deserializer);

	std::unique_ptr<CreateInfo> Copy() const override;
	std::string ToString() const override;
};

} // namespace duckdb
