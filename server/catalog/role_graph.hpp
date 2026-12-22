#pragma once

#include "iresearch/catalog/acl.hpp"
#include "iresearch/catalog/catalog_transaction.hpp"
#include "iresearch/common/enums/role_capability.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

#include <absl/algorithm/container.h>

namespace duckdb {
class Catalog;
class ClientContext;

enum class RoleOption : uint32_t {
	None = 0x0,
	Superuser = 0x1,
	Inherit = 0x2,
	CreateRole = 0x4,
	CreateDb = 0x8,
	Login = 0x10,
	Replication = 0x20,
	BypassRls = 0x40,
};

constexpr RoleOption operator|(RoleOption a, RoleOption b) {
	return static_cast<RoleOption>(static_cast<uint32_t>(a) | static_cast<uint32_t>(b));
}
constexpr RoleOption operator&(RoleOption a, RoleOption b) {
	return static_cast<RoleOption>(static_cast<uint32_t>(a) & static_cast<uint32_t>(b));
}
constexpr RoleOption operator~(RoleOption a) {
	return static_cast<RoleOption>(~static_cast<uint32_t>(a));
}
constexpr bool HasOption(RoleOption options, RoleOption option) {
	return (options & option) == option;
}

struct RoleOptionKeyword {
	RoleOption option;
	std::string_view keyword;
};

inline constexpr RoleOptionKeyword ROLE_OPTIONS[] = {
    {RoleOption::Superuser, "SUPERUSER"}, {RoleOption::CreateDb, "CREATEDB"}, {RoleOption::CreateRole, "CREATEROLE"},
    {RoleOption::Inherit, "INHERIT"},     {RoleOption::Login, "LOGIN"},       {RoleOption::Replication, "REPLICATION"},
    {RoleOption::BypassRls, "BYPASSRLS"},
};

DUCKDB_API std::string RoleOptionsToSQL(RoleOption set_options, RoleOption clear_options);

struct Membership {
	idx_t role = 0;
	idx_t grantor = 0;
	bool admin_option = false;
	bool inherit_option = true;
	bool set_option = true;

	bool operator==(const Membership &rhs) const = default;

	void Serialize(Serializer &serializer) const;
	static Membership Deserialize(Deserializer &deserializer);
};

struct RoleAccess {
	idx_t role = 0;
	RoleOption options = RoleOption::None;
	bool is_superuser = false;
	bool owns_builtins = false;
	RoleCapability predefined = RoleCapability::None;
	std::span<const uint64_t> closure_filter;
	std::span<const idx_t> closure;
	std::span<const idx_t> settable;
	std::span<const idx_t> administered;
	std::span<const idx_t> memberships;

	DUCKDB_API static const RoleAccess &System();
	bool IsSystem() const {
		return this == &System();
	}
	bool Has(RoleOption option) const {
		return HasOption(options, option);
	}
	bool Uses(idx_t other) const;
	bool Uses(RoleCapability roles) const {
		return (predefined & roles) != RoleCapability::None;
	}
	bool MemberOf(idx_t other) const {
		return is_superuser || Uses(other);
	}
	bool CanSet(idx_t other) const;
	bool AdminOf(idx_t other) const {
		return absl::c_binary_search(administered, other);
	}
	bool BelongsTo(idx_t other) const {
		return other == role || absl::c_binary_search(memberships, other);
	}
	AclMode PredefinedRoleModes(CatalogType type) const;
	bool Can(CatalogType type, std::span<const AclItem> acl, AclMode need) const;
	bool Can(CatalogType type, const Permissions &permissions, AclMode need) const;
	bool CanAny(CatalogType type, const Permissions &permissions, AclMode need) const;
	AclMode HeldModes(std::span<const AclItem> acl) const;
	AclMode GrantableModes(std::span<const AclItem> acl) const;
};

class SecuritySnapshot {
public:
	struct Role {
		idx_t role = 0;
		RoleOption options = RoleOption::None;
		std::vector<idx_t> closure;
		std::vector<idx_t> settable;
		std::vector<idx_t> administered;
		std::vector<idx_t> memberships;
	};
	struct Node {
		std::string name;
		RoleOption options = RoleOption::None;
		std::vector<Membership> member_of;
	};

	SecuritySnapshot(irs::containers::NodeHashMap<idx_t, Node> nodes, irs::containers::NodeHashMap<std::string, idx_t> database_owners);
	SecuritySnapshot(const SecuritySnapshot &base, idx_t owner);
	~SecuritySnapshot();

	SecuritySnapshot(const SecuritySnapshot &) = delete;
	SecuritySnapshot &operator=(const SecuritySnapshot &) = delete;

	DUCKDB_API static std::shared_ptr<const SecuritySnapshot> Build(Catalog &catalog, CatalogTransaction transaction);
	optional_ptr<const SecuritySnapshot> InDatabase(std::string_view database) const;

	optional_ptr<const RoleAccess> Access(idx_t role) const;
	optional_ptr<const Node> Find(idx_t role) const;
	optional_idx FindByName(std::string_view name) const;
	std::string_view NameOf(idx_t role) const;
	std::vector<idx_t> InheritedRoles(idx_t role) const;
	optional_idx BestAdmin(idx_t member, idx_t role) const;

	const idx_t version;

private:
	std::vector<idx_t> Reachable(idx_t role, bool Membership::*option) const;
	Role Compute(idx_t role) const;
	void Install(std::vector<Role> roles_p);

	optional_ptr<const SecuritySnapshot> base;
	std::vector<idx_t> arena;
	std::vector<RoleAccess> roles;
	irs::containers::NodeHashMap<idx_t, Node> nodes;
	irs::containers::NodeHashMap<std::string, idx_t> by_name;
	irs::containers::NodeHashMap<std::string, idx_t> database_owners;
	irs::containers::NodeHashMap<idx_t, std::shared_ptr<const SecuritySnapshot>> derived;
};

class SessionSecurity {
public:
	std::shared_ptr<const SecuritySnapshot> snapshot;
	idx_t current_role_id = DConstants::INVALID_INDEX;
	idx_t session_role = DConstants::INVALID_INDEX;

	const RoleAccess &CurrentRole() const {
		return *current_role;
	}
	idx_t Version() const {
		return snapshot ? snapshot->version : 0;
	}
	DUCKDB_API void SetCurrentRole(ClientContext &context, idx_t role);
	DUCKDB_API void Refresh(ClientContext &context);
	DUCKDB_API optional_ptr<const SecuritySnapshot> SnapshotIn(std::string_view database) const;
	DUCKDB_API const RoleAccess &AccessIn(const RoleAccess &role, std::string_view database) const;

private:
	void Install(ClientContext &context, std::shared_ptr<const SecuritySnapshot> installed);

	optional_ptr<const RoleAccess> current_role = &RoleAccess::System();
	RoleAccess unknown_role;
	std::shared_ptr<const SecuritySnapshot> local;
	idx_t local_version = 0;
	std::shared_ptr<const SecuritySnapshot> base;
	Identifier database;
};

} // namespace duckdb
