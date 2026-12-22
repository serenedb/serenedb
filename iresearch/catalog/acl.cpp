#include "iresearch/catalog/acl.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/column_list.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <bit>

namespace duckdb {

AclMode FindPrivilege(std::string_view keyword) {
	if (absl::EqualsIgnoreCase(keyword, "TEMP")) {
		return AclMode::CreateTemp;
	}
	auto privilege = absl::c_find_if(ACL_PRIVILEGES, [&](const AclPrivilege &candidate) {
		return absl::EqualsIgnoreCase(keyword, candidate.keyword);
	});
	return privilege == std::end(ACL_PRIVILEGES) ? AclMode::NoRights : privilege->mode;
}

bool Permissions::TryParsePrivilege(std::string_view keyword, CatalogType acl_class, AclMode &result) {
	const auto allowed = ObjectKindOf(acl_class).privileges;
	if (absl::EqualsIgnoreCase(keyword, "ALL")) {
		result = allowed;
		return true;
	}
	result = FindPrivilege(keyword);
	return result != AclMode::NoRights && (allowed & result) == result;
}

std::vector<AclItem> Permissions::AclDefault(CatalogType acl_class, idx_t owner) {
	std::vector<AclItem> acl;
	const auto kind = ObjectKindOf(acl_class);
	if (kind.privileges == AclMode::NoRights) {
		return acl;
	}
	if (kind.public_privileges != AclMode::NoRights) {
		acl.push_back(AclItem {ACL_ID_PUBLIC, owner, kind.public_privileges, AclMode::NoRights});
	}
	acl.push_back(AclItem {owner, owner, kind.privileges, AclMode::NoRights});
	return acl;
}

static AclMode HeldBy(std::span<const AclItem> acl, idx_t role, AclMode AclItem::*field) {
	AclMode held = AclMode::NoRights;
	for (auto &item : acl) {
		if (item.grantee == role) {
			held |= item.*field;
		}
	}
	return held;
}

Grantor BestGrantor(std::span<const idx_t> roles, idx_t owner, AclMode needed, std::span<const AclItem> acl,
                    std::span<const AclItem> column_acl) {
	if (roles.empty() || roles.front() == owner) {
		return {owner, needed};
	}
	Grantor best {roles.front(), AclMode::NoRights};
	int best_count = 0;
	for (auto role : roles) {
		const auto options =
		    role == owner
		        ? needed
		        : (HeldBy(acl, role, &AclItem::grant_option) | HeldBy(column_acl, role, &AclItem::grant_option)) &
		              needed;
		if (options == needed) {
			return {role, options};
		}
		const auto count = std::popcount(static_cast<uint64_t>(options));
		if (count > best_count) {
			best = {role, options};
			best_count = count;
		}
	}
	return best;
}

static void Grant(std::vector<AclItem> &acl, idx_t grantee, idx_t grantor, AclMode privs, AclMode options) {
	auto item = absl::c_find_if(
	    acl, [&](const AclItem &entry) { return entry.grantee == grantee && entry.grantor == grantor; });
	if (item == acl.end()) {
		acl.push_back(AclItem {grantee, grantor, privs, options});
		return;
	}
	item->privs |= privs;
	item->grant_option |= options;
}

struct AclRoles {
	idx_t owner;
	std::span<const idx_t> inheriting;
	std::span<const idx_t> inherited;

	bool HasPrivilegesOf(idx_t role, idx_t other) const {
		if (role == other) {
			return true;
		}
		for (idx_t i = 0; i < inheriting.size(); i++) {
			if (inheriting[i] == role && inherited[i] == other) {
				return true;
			}
		}
		return false;
	}

	AclMode GrantOptions(std::span<const AclItem> acl, idx_t role) const {
		struct Derived {
			idx_t grantee;
			AclMode options;
		};
		std::vector<Derived> derived;
		const auto held = [&](idx_t of) {
			if (HasPrivilegesOf(of, owner)) {
				return ~AclMode::NoRights;
			}
			AclMode options = AclMode::NoRights;
			for (auto &entry : derived) {
				if (HasPrivilegesOf(of, entry.grantee)) {
					options |= entry.options;
				}
			}
			return options;
		};
		for (bool grew = true; grew;) {
			grew = false;
			for (auto &item : acl) {
				const auto granted = item.grant_option & held(item.grantor);
				if (granted == AclMode::NoRights) {
					continue;
				}
				auto entry = absl::c_find_if(
				    derived, [&](const Derived &candidate) { return candidate.grantee == item.grantee; });
				if (entry == derived.end()) {
					derived.push_back({item.grantee, granted});
					grew = true;
				} else if ((entry->options | granted) != entry->options) {
					entry->options |= granted;
					grew = true;
				}
			}
		}
		return held(role);
	}
};

static void Revoke(std::vector<AclItem> &acl, idx_t grantee, idx_t grantor, AclMode privs, bool option_only, bool cascade,
                   const AclRoles &roles) {
	auto item = absl::c_find_if(
	    acl, [&](const AclItem &entry) { return entry.grantee == grantee && entry.grantor == grantor; });
	if (item == acl.end()) {
		return;
	}
	auto lost = item->grant_option & privs;
	if (!option_only) {
		item->privs &= ~privs;
	}
	item->grant_option &= ~privs;
	if (item->GrantsNothing()) {
		acl.erase(item);
	}
	if (grantee == roles.owner || grantee == ACL_ID_PUBLIC) {
		return;
	}
	lost &= ~roles.GrantOptions(acl, grantee);
	while (lost != AclMode::NoRights) {
		auto dependent = absl::c_find_if(acl, [&](const AclItem &entry) {
			return entry.grantor == grantee && (entry.privs & lost) != AclMode::NoRights;
		});
		if (dependent == acl.end()) {
			return;
		}
		if (!cascade) {
			throw Exception(irs::containers::NodeHashMap<std::string, std::string> {{"hint", "Use CASCADE to revoke them too."}},
			                ExceptionType::DEPENDENCY, "dependent privileges exist");
		}
		Revoke(acl, dependent->grantee, grantee, lost, false, cascade, roles);
	}
}

static void CheckCircularity(const std::vector<AclItem> &acl, idx_t grantee, idx_t grantor, AclMode options,
                             const AclRoles &roles) {
	if (grantor == roles.owner) {
		return;
	}
	auto independent = acl;
	for (;;) {
		auto held = absl::c_find_if(independent, [&](const AclItem &entry) {
			return entry.grantee == grantee && entry.grant_option != AclMode::NoRights;
		});
		if (held == independent.end()) {
			break;
		}
		Revoke(independent, held->grantee, held->grantor, held->privs | held->grant_option, false, true, roles);
	}
	if ((options & ~roles.GrantOptions(independent, grantor)) != AclMode::NoRights) {
		throw Exception({{"error_subtype", "INVALID_GRANT_OPERATION"}}, ExceptionType::INVALID_INPUT,
		                "grant options cannot be granted back to your own grantor");
	}
}

static void ReplaceOwner(std::vector<AclItem> &acl, idx_t old_owner, idx_t new_owner) {
	std::vector<AclItem> replaced;
	for (auto item : acl) {
		if (item.grantee == old_owner) {
			item.grantee = new_owner;
		}
		if (item.grantor == old_owner) {
			item.grantor = new_owner;
		}
		Grant(replaced, item.grantee, item.grantor, item.privs, item.grant_option);
	}
	acl = std::move(replaced);
}

static void Apply(std::vector<AclItem> &acl, idx_t grantor, AclMode grantable, AclMode privileges,
                  const AlterPermissionsInfo &info, const AclRoles &roles) {
	if (info.revoke) {
		Revoke(acl, info.grantee_id, grantor, privileges, info.option_only, info.cascade, roles);
		return;
	}
	const auto granted = privileges & grantable;
	if (granted != AclMode::NoRights) {
		const bool option = info.with_grant_option && info.grantee_id != ACL_ID_PUBLIC;
		if (option) {
			CheckCircularity(acl, info.grantee_id, grantor, granted, roles);
		}
		Grant(acl, info.grantee_id, grantor, granted, option ? granted : AclMode::NoRights);
	}
}

static std::vector<AclItem> &ColumnRow(std::vector<ColumnAcl> &columns, const Identifier &column) {
	const IdentifierEquality same_name {true};
	auto row = absl::c_find_if(columns, [&](const ColumnAcl &entry) { return same_name(entry.column, column); });
	if (row != columns.end()) {
		return row->acl;
	}
	columns.push_back(ColumnAcl {column, {}});
	return columns.back().acl;
}

static void ApplyGrant(const AlterPermissionsInfo &info, Permissions &permissions, CatalogType acl_class,
                       optional_ptr<std::vector<ColumnAcl>> columns) {
	const auto owner = permissions.owner;
	auto stored = permissions.UsesDefaultAcl() ? Permissions::AclDefault(acl_class, owner) : permissions.acl;
	idx_t grantor = owner;
	if (!info.best_grantor && !info.grantors.empty() && !absl::c_linear_search(info.grantors, owner)) {
		const auto holder = absl::c_find_if(info.grantors, [&](idx_t role) {
			auto held = HeldBy(stored, role, &AclItem::grant_option);
			if (columns) {
				for (auto &column : *columns) {
					held |= HeldBy(column.acl, role, &AclItem::grant_option);
				}
			}
			return held != AclMode::NoRights;
		});
		grantor = holder == info.grantors.end() ? info.grantors[0] : *holder;
	}
	const auto choose = [&](AclMode needed, std::span<const AclItem> column_acl) {
		return BestGrantor(info.best_grantor ? std::span<const idx_t>(info.grantors)
		                                     : std::span<const idx_t>(&grantor, 1),
		                   owner, needed, stored, column_acl);
	};
	const AclRoles roles {owner, info.inheriting_roles, info.inherited_roles};

	if (!info.column_privileges.empty() && !columns) {
		throw InvalidInputException("column privileges are only valid for relations");
	}
	if (columns) {
		for (auto &column_privilege : info.column_privileges) {
			ColumnRow(*columns, column_privilege.column);
		}
		const IdentifierEquality same_name {true};
		const auto implied = info.revoke ? info.privileges & ACL_COLUMN_PRIVILEGES : AclMode::NoRights;
		for (auto &column : *columns) {
			auto privileges = implied;
			for (auto &column_privilege : info.column_privileges) {
				if (same_name(column_privilege.column, column.column)) {
					privileges |= column_privilege.privileges & ACL_COLUMN_PRIVILEGES;
				}
			}
			if (privileges != AclMode::NoRights) {
				const auto chosen = choose(privileges, column.acl);
				Apply(column.acl, chosen.role, chosen.options, privileges, info, roles);
			}
		}
		std::erase_if(*columns, [](const ColumnAcl &column) { return column.acl.empty(); });
	}

	if (info.privileges != AclMode::NoRights) {
		const auto chosen = choose(info.privileges, {});
		Apply(stored, chosen.role, chosen.options, info.privileges, info, roles);
		permissions.acl = std::move(stored);
		permissions.acl_emptied = permissions.acl.empty();
	}
}

void AlterPermissionsInfo::ApplyTo(Permissions &permissions, CatalogType entry_type,
                                   optional_ptr<std::vector<ColumnAcl>> columns) const {
	auto &info = *this;
	D_ASSERT(!info.drop_owned_role_id && info.default_objtype == CatalogType::INVALID);
	auto &owner = permissions.owner;
	auto &acl = permissions.acl;
	if (!info.new_owner.empty()) {
		if (info.new_owner_id == owner) {
			return;
		}
		ReplaceOwner(acl, owner, info.new_owner_id);
		if (columns) {
			for (auto &column : *columns) {
				ReplaceOwner(column.acl, owner, info.new_owner_id);
			}
		}
		owner = info.new_owner_id;
		return;
	}
	ApplyGrant(info, permissions, ObjectKindOf(entry_type).acl_class, columns);
}

static std::vector<AclItem> DefaultAclBaseline(idx_t scope, CatalogType objtype, idx_t role) {
	return scope == 0 ? Permissions::AclDefault(objtype, role) : std::vector<AclItem> {};
}

void AlterPermissionsInfo::ApplyToDatabase(CreatePermissions &permissions) const {
	auto &info = *this;
	auto &defaults = permissions.defaults;
	if (info.drop_owned_role_id) {
		const auto role = info.drop_owned_role_id;
		for (auto &row : defaults) {
			Revoke(row.acl, role, row.role, ~AclMode::NoRights, false, true, AclRoles {row.role, {}, {}});
		}
		std::erase_if(defaults, [&](const DefaultAcl &row) {
			return row.role == role ||
			       absl::c_is_permutation(row.acl, DefaultAclBaseline(row.scope, row.objtype, row.role));
		});
		return;
	}
	if (info.default_objtype == CatalogType::INVALID) {
		ApplyTo(permissions, CatalogType::DATABASE_ENTRY, nullptr);
		return;
	}
	auto row = absl::c_find_if(defaults, [&](const DefaultAcl &entry) {
		return entry.role == info.target_role && entry.scope == info.default_scope &&
		       entry.objtype == info.default_objtype;
	});
	const auto baseline = DefaultAclBaseline(info.default_scope, info.default_objtype, info.target_role);
	auto row_acl = row == defaults.end() ? baseline : row->acl;
	Apply(row_acl, info.target_role, ObjectKindOf(info.default_objtype).privileges, info.privileges, info,
	      AclRoles {info.target_role, info.inheriting_roles, info.inherited_roles});
	if (absl::c_is_permutation(row_acl, baseline)) {
		if (row != defaults.end()) {
			defaults.erase(row);
		}
	} else if (row == defaults.end()) {
		defaults.push_back(DefaultAcl {info.target_role, info.default_scope, info.default_objtype, std::move(row_acl),
		                               info.default_acl_oid});
	} else {
		row->acl = std::move(row_acl);
	}
}

void AlterPermissionsInfo::ApplyTo(Permissions &permissions, CatalogType entry_type, ColumnList &columns) const {
	std::vector<ColumnAcl> column_acls;
	for (auto &column : columns.Logical()) {
		if (!column.Acl().empty()) {
			column_acls.push_back(ColumnAcl {column.Name(), column.Acl()});
		}
	}
	ApplyTo(permissions, entry_type, &column_acls);
	for (auto &column : columns.Logical()) {
		const auto acl = FindColumnAcl(column_acls, column.Name());
		columns.GetColumnMutable(column.Logical()).SetAcl(std::vector<AclItem>(acl.begin(), acl.end()));
	}
}

void Permissions::AssignOwner(idx_t new_owner, CatalogType objtype, std::span<const DefaultAcl> defaults,
                              optional_idx schema) {
	owner = new_owner;
	auto row = [&](idx_t scope) -> optional_ptr<const DefaultAcl> {
		auto found = absl::c_find_if(defaults, [&](const DefaultAcl &entry) {
			return entry.role == new_owner && entry.objtype == objtype && entry.scope == scope;
		});
		return found == defaults.end() ? nullptr : &*found;
	};
	auto global = row(0);
	optional_ptr<const DefaultAcl> in_schema;
	if (schema.IsValid()) {
		in_schema = row(schema.GetIndex());
	}
	if (!global && !in_schema) {
		return;
	}
	const auto builtin = AclDefault(objtype, new_owner);
	auto granted = global ? global->acl : builtin;
	if (in_schema) {
		for (auto &item : in_schema->acl) {
			Grant(granted, item.grantee, item.grantor, item.privs, item.grant_option);
		}
	}
	if (absl::c_is_permutation(granted, builtin)) {
		granted.clear();
	}
	acl = std::move(granted);
}

std::span<const AclItem> FindColumnAcl(const std::vector<ColumnAcl> &columns, const Identifier &column) {
	const IdentifierEquality same_name {true};
	auto row = absl::c_find_if(columns, [&](const ColumnAcl &entry) { return same_name(entry.column, column); });
	return row == columns.end() ? std::span<const AclItem> {} : std::span<const AclItem>(row->acl);
}

} // namespace duckdb
