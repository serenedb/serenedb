#include "iresearch/catalog/catalog_entry/role_entry.hpp"

#include "iresearch/catalog/acl.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"

#include <absl/algorithm/container.h>

namespace duckdb {

RoleEntry::RoleEntry(Catalog &catalog, CreateRoleInfo &info)
    : InCatalogEntry(CatalogType::ROLE_ENTRY, catalog, info.GetQualifiedName().Name(), info.oid), options(info.options),
      member_of(info.member_of), predefined(info.oid != 0 && info.oid < BOOTSTRAP_ROLE_OID),
      conn_limit(info.conn_limit), valid_until(info.valid_until), password(info.password), config(info.config) {
	comment = info.comment;
	tags = info.tags;
}

unique_ptr<CreateInfo> RoleEntry::GetInfo() const {
	auto info = make_uniq<CreateRoleInfo>();
	info->SetName(name);
	info->oid = oid;
	info->options = options;
	info->conn_limit = conn_limit;
	info->valid_until = valid_until;
	info->password = password;
	info->member_of = member_of;
	info->config = config;
	info->comment = comment;
	info->tags = tags;
	return std::move(info);
}

unique_ptr<CatalogEntry> RoleEntry::Copy(ClientContext &context) const {
	auto info = GetInfo();
	return make_uniq<RoleEntry>(catalog, info->Cast<CreateRoleInfo>());
}

static void ApplyMembership(ClientContext &context, const Identifier &member, const AlterRoleInfo &alter,
                            CreateRoleInfo &next) {
	const auto granted = [&](const Membership &edge) {
		return edge.role == alter.grant_role_id &&
		       (!alter.grantor_specific || !alter.grantor_id || edge.grantor == alter.grantor_id);
	};
	const auto notify = [&](std::string_view subtype, std::string_view verb) {
		auto roles = context.security.snapshot ? context.security.snapshot : context.db->GetSecurity();
		context.WarnUser(StringUtil::Format("role \"%s\" %s membership in role \"%s\" by role \"%s\"",
		                                    member.GetIdentifierName(), string(verb),
		                                    string(roles->NameOf(alter.grant_role_id)),
		                                    string(roles->NameOf(alter.grantor_id))),
		                 subtype);
	};
	auto it = absl::c_find_if(next.member_of, granted);
	if (alter.revoke && (!alter.grantor_id || (!alter.grantor_specific && !alter.option_only))) {
		std::erase_if(next.member_of, granted);
	} else if (it == next.member_of.end()) {
		if (alter.revoke) {
			notify({}, "has not been granted");
		} else {
			next.member_of.push_back(Membership {
			    alter.grant_role_id, alter.grantor_id, alter.admin_option == 1,
			    alter.inherit_option == -1 ? HasOption(next.options, RoleOption::Inherit) : alter.inherit_option == 1,
			    alter.set_option != 0});
		}
	} else if (alter.revoke && !alter.option_only) {
		next.member_of.erase(it);
	} else {
		auto edge = *it;
		if (alter.admin_option != -1) {
			edge.admin_option = alter.admin_option == 1;
		}
		if (alter.inherit_option != -1) {
			edge.inherit_option = alter.inherit_option == 1;
		}
		if (alter.set_option != -1) {
			edge.set_option = alter.set_option == 1;
		}
		if (!alter.revoke && edge == *it) {
			notify("SUCCESSFUL_COMPLETION", "has already been granted");
		}
		*it = edge;
	}
}

unique_ptr<CatalogEntry> RoleEntry::AlterEntry(ClientContext &context, AlterInfo &info) {
	if (info.type != AlterType::ALTER_ROLE) {
		return InCatalogEntry::AlterEntry(context, info);
	}
	auto &alter = info.Cast<AlterRoleInfo>();
	auto copy = GetInfo();
	auto &next = copy->Cast<CreateRoleInfo>();
	next.options = (next.options | alter.set_options) & ~alter.clear_options;
	if (alter.set_password) {
		next.password = alter.password;
	}
	if (alter.set_conn_limit) {
		next.conn_limit = alter.conn_limit;
	}
	if (alter.set_valid_until) {
		next.valid_until = alter.valid_until;
	}
	if (!alter.new_name.empty()) {
		next.SetName(alter.new_name);
	}
	Settings::ApplyConfigChange(next.config, alter.set_config, alter.reset_config, alter.reset_all_config);
	if (alter.grant_role_id != 0) {
		ApplyMembership(context, name, alter, next);
	}
	return make_uniq<RoleEntry>(catalog, next);
}

} // namespace duckdb
