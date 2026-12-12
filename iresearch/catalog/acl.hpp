#pragma once

#include "iresearch/catalog/privileges.hpp"
#include "iresearch/common/constants.hpp"
#include "iresearch/common/enums/catalog_type.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/vector.hpp"

#include <span>
#include <string_view>

namespace duckdb {

constexpr idx_t ACL_ID_PUBLIC = 0;
constexpr idx_t BOOTSTRAP_ROLE_OID = 16384;

DUCKDB_API AclMode FindPrivilege(std::string_view keyword);

struct AclItem {
	idx_t grantee = 0;
	idx_t grantor = 0;
	AclMode privs = AclMode::NoRights;
	AclMode grant_option = AclMode::NoRights;

	bool operator==(const AclItem &rhs) const = default;
	bool GrantsNothing() const {
		return privs == AclMode::NoRights && grant_option == AclMode::NoRights;
	}

	void Serialize(Serializer &serializer) const;
	static AclItem Deserialize(Deserializer &deserializer);
};

struct DefaultAcl {
	idx_t role = 0;
	idx_t scope = 0;
	CatalogType objtype = CatalogType::INVALID;
	vector<AclItem> acl;
	idx_t oid = 0;

	bool operator==(const DefaultAcl &rhs) const = default;

	void Serialize(Serializer &serializer) const;
	static DefaultAcl Deserialize(Deserializer &deserializer);
};

struct ColumnPrivilege {
	Identifier column;
	AclMode privileges = AclMode::NoRights;

	bool operator==(const ColumnPrivilege &rhs) const = default;

	void Serialize(Serializer &serializer) const;
	static ColumnPrivilege Deserialize(Deserializer &deserializer);
};

struct ColumnAcl {
	Identifier column;
	vector<AclItem> acl;

	bool operator==(const ColumnAcl &rhs) const {
		return column == rhs.column && acl.size() == rhs.acl.size() && (acl.empty() || acl == rhs.acl);
	}

	void Serialize(Serializer &serializer) const;
	static ColumnAcl Deserialize(Deserializer &deserializer);
};

struct Permissions {
	idx_t owner = 0;
	vector<AclItem> acl;
	bool acl_emptied = false;

	bool operator==(const Permissions &rhs) const {
		return owner == rhs.owner && acl_emptied == rhs.acl_emptied && acl.size() == rhs.acl.size() &&
		       (acl.empty() || acl == rhs.acl);
	}
	bool UsesDefaultAcl() const {
		return acl.empty() && !acl_emptied;
	}

	static bool TryParsePrivilege(std::string_view keyword, CatalogType acl_class, AclMode &result);
	static vector<AclItem> AclDefault(CatalogType acl_class, idx_t owner);

	void AssignOwner(idx_t new_owner, CatalogType objtype, std::span<const DefaultAcl> defaults, optional_idx schema);

	void Serialize(Serializer &serializer) const;
	static Permissions Deserialize(Deserializer &deserializer);
};

struct CreatePermissions : Permissions {
	vector<DefaultAcl> defaults;

	using Permissions::operator=;
	bool operator==(const CreatePermissions &rhs) const {
		return Permissions::operator==(rhs) && defaults.size() == rhs.defaults.size() &&
		       (defaults.empty() || defaults == rhs.defaults);
	}

	void Serialize(Serializer &serializer) const;
	static CreatePermissions Deserialize(Deserializer &deserializer);
};

DUCKDB_API std::span<const AclItem> FindColumnAcl(const vector<ColumnAcl> &columns, const Identifier &column);

struct Grantor {
	idx_t role = 0;
	AclMode options = AclMode::NoRights;
};

DUCKDB_API Grantor BestGrantor(std::span<const idx_t> roles, idx_t owner, AclMode needed, std::span<const AclItem> acl,
                               std::span<const AclItem> column_acl = {});

} // namespace duckdb
