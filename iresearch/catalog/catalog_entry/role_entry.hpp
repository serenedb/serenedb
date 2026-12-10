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
	const vector<Membership> &MemberOf() const {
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
	const string &Password() const {
		return password;
	}
	const vector<string> &Config() const {
		return config;
	}

	unique_ptr<CatalogEntry> Copy(ClientContext &context) const override;
	unique_ptr<CatalogEntry> AlterEntry(ClientContext &context, AlterInfo &info) override;
	unique_ptr<CreateInfo> GetInfo() const override;

private:
	RoleOption options;
	vector<Membership> member_of;
	bool predefined;
	int32_t conn_limit;
	int64_t valid_until;
	string password;
	vector<string> config;
};

} // namespace duckdb
