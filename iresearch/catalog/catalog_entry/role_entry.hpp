#pragma once

#include "iresearch/catalog/catalog_entry.hpp"
#include "iresearch/catalog/role_graph.hpp"
#include "iresearch/parser/parsed_data/create_role_info.hpp"

namespace duckdb {

class RoleEntry : public InCatalogEntry {
public:
	static constexpr const CatalogType Type = CatalogType::ROLE_ENTRY;
	static constexpr const char *Name = "role";

	RoleEntry(Catalog &catalog, CreateRoleInfo &info);

	RoleOption Options() const {
		return options;
	}
	bool IsSuperuser() const {
		return HasOption(options, RoleOption::Superuser);
	}
	bool CanLogin() const {
		return HasOption(options, RoleOption::Login);
	}
	const std::vector<Membership> &MemberOf() const {
		return member_of;
	}
	bool IsPredefined() const {
		return predefined;
	}
	int32_t ConnLimit() const {
		return conn_limit;
	}
	int64_t ValidUntil() const {
		return valid_until;
	}
	bool HasValidUntil() const {
		return valid_until != 0;
	}
	const std::string &Password() const {
		return password;
	}
	const std::vector<std::string> &Config() const {
		return config;
	}

	std::unique_ptr<CatalogEntry> Copy(ClientContext &context) const override;
	std::unique_ptr<CatalogEntry> AlterEntry(ClientContext &context, AlterInfo &info) override;
	std::unique_ptr<CreateInfo> GetInfo() const override;

private:
	RoleOption options;
	std::vector<Membership> member_of;
	bool predefined;
	int32_t conn_limit;
	int64_t valid_until;
	std::string password;
	std::vector<std::string> config;
};

} // namespace duckdb
