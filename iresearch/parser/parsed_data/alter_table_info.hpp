//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/alter_table_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/acl.hpp"
#include "iresearch/catalog/role_graph.hpp"
#include "iresearch/common/enums/trigger_type.hpp"
#include <optional>
#include "iresearch/parser/parsed_data/alter_info.hpp"
#include "iresearch/parser/parsed_data/create_info.hpp"
#include "iresearch/parser/column_definition.hpp"
#include "iresearch/parser/column_list.hpp"
#include "iresearch/parser/constraint.hpp"
#include "iresearch/parser/result_modifier.hpp"
#include "iresearch/parser/role_spec.hpp"

#include "iresearch/common/identifier.hpp"
namespace duckdb {

enum class AlterForeignKeyType : uint8_t { AFT_ADD = 0, AFT_DELETE = 1 };

//===--------------------------------------------------------------------===//
// Change Ownership
//===--------------------------------------------------------------------===//
struct ChangeOwnershipInfo : public AlterInfo {
	ChangeOwnershipInfo(CatalogType entry_catalog_type, AlterEntryData data, Identifier owner_schema,
	                    Identifier owner_name);

	// Catalog type refers to the entry type, since this struct is usually built from an
	// ALTER <TYPE> <schema>.<name> OWNED BY <owner_schema>.<owner_name> statement
	// here it is only possible to know the type of who is to be owned
	CatalogType entry_catalog_type;

	Identifier owner_schema;
	Identifier owner_name;
	std::vector<Identifier> owner_path;

public:
	CatalogType GetCatalogType() const override;
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterInfo> Deserialize(Deserializer &deserializer);

	explicit ChangeOwnershipInfo();
};

//===--------------------------------------------------------------------===//
// Set Comment
//===--------------------------------------------------------------------===//
struct SetCommentInfo : public AlterInfo, public RoutineReference {
	SetCommentInfo(CatalogType entry_catalog_type, Identifier entry_catalog, Identifier entry_schema,
	               Identifier entry_name, Value new_comment_value_p, OnEntryNotFound if_not_found);

	CatalogType entry_catalog_type;
	bool is_domain = false;
	Value comment_value;

public:
	CatalogType GetCatalogType() const override;
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterInfo> Deserialize(Deserializer &deserializer);

	explicit SetCommentInfo();
};

//===--------------------------------------------------------------------===//
// Set Schema
//===--------------------------------------------------------------------===//
struct SetSchemaInfo : public AlterInfo, public RoutineReference {
	SetSchemaInfo(CatalogType entry_catalog_type, const AlterEntryData &data, Identifier new_schema);

	CatalogType entry_catalog_type;
	bool is_domain = false;
	Identifier new_schema;

public:
	CatalogType GetCatalogType() const override;
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	optional_ptr<const Identifier> GetNewSchema() const override {
		return &new_schema;
	}

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterInfo> Deserialize(Deserializer &deserializer);

	explicit SetSchemaInfo();
};

struct AlterPermissionsInfo : public AlterInfo, public RoutineReference {
	AlterPermissionsInfo(CatalogType entry_catalog_type, QualifiedName entry_name);

	CatalogType entry_catalog_type;
	bool best_grantor = false;
	bool revoke = false;
	bool with_grant_option = false;
	bool option_only = false;
	bool cascade = false;
	CatalogType default_objtype = CatalogType::INVALID;
	bool all_in_schema = false;
	bool is_domain = false;
	RoleSpec new_owner;
	idx_t new_owner_id = 0;
	AclMode privileges = AclMode::NoRights;
	std::vector<ColumnPrivilege> column_privileges;
	RoleSpec grantee;
	idx_t grantee_id = ACL_ID_PUBLIC;
	RoleSpec granted_by;
	std::vector<idx_t> grantors;
	std::vector<idx_t> inheriting_roles;
	std::vector<idx_t> inherited_roles;
	idx_t target_role = 0;
	idx_t default_scope = 0;
	idx_t default_acl_oid = 0;
	idx_t drop_owned_role_id = 0;
	std::vector<ObjectReference> objects;
	std::vector<RoleSpec> grantees;
	std::vector<idx_t> grantee_ids;
	std::vector<RoleSpec> for_roles;
	std::vector<idx_t> target_roles;
	std::vector<QualifiedName> default_schemas;
	std::vector<idx_t> default_scopes;

public:
	CatalogType GetCatalogType() const override;
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	void ApplyTo(Permissions &permissions, CatalogType entry_type, optional_ptr<std::vector<ColumnAcl>> columns) const;
	void ApplyTo(Permissions &permissions, CatalogType entry_type, ColumnList &columns) const;
	void ApplyToDatabase(CreatePermissions &permissions) const;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterInfo> Deserialize(Deserializer &deserializer);

	explicit AlterPermissionsInfo();
};

struct ReplaceDefinitionInfo : public AlterInfo {
	explicit ReplaceDefinitionInfo(std::unique_ptr<CreateInfo> definition);
	~ReplaceDefinitionInfo() override;

	std::unique_ptr<CreateInfo> definition;

public:
	CatalogType GetCatalogType() const override;
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterInfo> Deserialize(Deserializer &deserializer);
};

struct AlterRoleInfo : public AlterInfo {
	explicit AlterRoleInfo(Identifier role);

	RoleOption set_options = RoleOption::None;
	RoleOption clear_options = RoleOption::None;
	bool set_password = false;
	bool null_password = false;
	bool set_conn_limit = false;
	int32_t conn_limit = -1;
	bool set_valid_until = false;
	bool reset_all_config = false;
	bool revoke = false;
	bool option_only = false;
	int8_t admin_option = -1;
	int8_t inherit_option = -1;
	int8_t set_option = -1;
	bool grantor_specific = false;
	bool cascade = false;
	bool alter_group = false;
	RoleSpecType role_type = RoleSpecType::NAME;
	std::string password;
	int64_t valid_until = 0;
	Identifier new_name;
	std::vector<std::string> reset_config;
	std::vector<std::string> set_config;
	RoleSpec grant_role;
	std::vector<RoleSpec> granted_roles;
	std::vector<idx_t> grantor_ids;
	std::vector<RoleSpec> members;
	idx_t grant_role_id = 0;
	idx_t grantor_id = 0;
	RoleSpec granted_by;

public:
	RoleSpec Target() const;
	CatalogType GetCatalogType() const override;
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterInfo> Deserialize(Deserializer &deserializer);

	explicit AlterRoleInfo();
};

struct AlterDatabaseSettingsInfo : public AlterInfo {
	explicit AlterDatabaseSettingsInfo(Identifier database);

	RoleSpec role;
	idx_t role_id = 0;
	std::vector<std::string> reset_config;
	std::vector<std::string> set_config;
	bool all_roles = false;
	bool reset_all_config = false;
	bool set_connection_limit = false;
	int32_t connection_limit = -1;
	bool set_allow_connections = false;
	bool allow_connections = true;

public:
	CatalogType GetCatalogType() const override;
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterInfo> Deserialize(Deserializer &deserializer);

	explicit AlterDatabaseSettingsInfo();
};

struct AlterOwnedInfo : public AlterInfo {
	AlterOwnedInfo();

	std::vector<RoleSpec> roles;
	RoleSpec new_owner;
	bool cascade = false;
	std::vector<idx_t> role_ids;
	idx_t new_owner_id = 0;
	std::vector<idx_t> grantors;
	std::vector<ObjectReference> objects;

public:
	CatalogType GetCatalogType() const override;
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterInfo> Deserialize(Deserializer &deserializer);
};

//===--------------------------------------------------------------------===//
// Alter Table
//===--------------------------------------------------------------------===//
enum class AlterTableType : uint8_t {
	INVALID = 0,
	RENAME_COLUMN = 1,
	RENAME_TABLE = 2,
	ADD_COLUMN = 3,
	REMOVE_COLUMN = 4,
	ALTER_COLUMN_TYPE = 5,
	SET_DEFAULT = 6,
	FOREIGN_KEY_CONSTRAINT = 7,
	SET_NOT_NULL = 8,
	DROP_NOT_NULL = 9,
	SET_COLUMN_COMMENT = 10,
	ADD_CONSTRAINT = 11,
	SET_PARTITIONED_BY = 12,
	SET_SORTED_BY = 13,
	ADD_FIELD = 14,
	REMOVE_FIELD = 15,
	RENAME_FIELD = 16,
	SET_TABLE_OPTIONS = 17,
	RESET_TABLE_OPTIONS = 18,
	DROP_CONSTRAINT = 200,
	RENAME_CONSTRAINT = 201,
	SET_TRIGGER_FIRING = 202,
	SET_COLUMN_COMPRESSION = 203,
};

struct AlterTableInfo : public AlterInfo {
	AlterTableInfo(AlterTableType type, const AlterEntryData &data);
	~AlterTableInfo() override;

	AlterTableType alter_table_type;

public:
	CatalogType GetCatalogType() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterInfo> Deserialize(Deserializer &deserializer);

protected:
	explicit AlterTableInfo(AlterTableType type);
};

//===--------------------------------------------------------------------===//
// RenameColumnInfo
//===--------------------------------------------------------------------===//
struct RenameColumnInfo : public AlterTableInfo {
	RenameColumnInfo(const AlterEntryData &data, Identifier old_name_p, Identifier new_name_p);
	~RenameColumnInfo() override;

	//! Column old name
	Identifier old_name;
	//! Column new name
	Identifier new_name;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);

private:
	RenameColumnInfo();
};

//===--------------------------------------------------------------------===//
// RenameFieldInfo
//===--------------------------------------------------------------------===//
struct RenameFieldInfo : public AlterTableInfo {
	RenameFieldInfo(const AlterEntryData &data, std::vector<Identifier> column_path, Identifier new_name_p);
	~RenameFieldInfo() override;

	//! Path to source field.
	std::vector<Identifier> column_path;
	//! New name of the column (field).
	Identifier new_name;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	Identifier GetColumnName() const override {
		return column_path[0];
	}

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);

private:
	RenameFieldInfo();
};

//===--------------------------------------------------------------------===//
// RenameTableInfo
//===--------------------------------------------------------------------===//
struct RenameTableInfo : public AlterTableInfo {
	RenameTableInfo(const AlterEntryData &data, Identifier new_name);
	~RenameTableInfo() override;

	//! Relation new name
	Identifier new_table_name;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	optional_ptr<const Identifier> GetNewName() const override {
		return &new_table_name;
	}

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);

private:
	RenameTableInfo();
};

//===--------------------------------------------------------------------===//
// AddColumnInfo
//===--------------------------------------------------------------------===//

struct AddColumnConstraints {
	bool add_not_null = false;
	bool add_unique = false;
	bool add_primary_key = false;
	bool serial = false;
	bool explicit_null = false;
};

struct AddColumnInfo : public AlterTableInfo {
	AddColumnInfo(const AlterEntryData &data, ColumnDefinition new_column_p, bool if_column_not_exists_p,
	              AddColumnConstraints add_column_constraints_p);
	~AddColumnInfo() override;

	//! Whether or not an error should be thrown if the column exist
	bool if_column_not_exists;
	//! Constraints applied via extra ALTER statements after the column is added
	AddColumnConstraints add_column_constraints;
	//! New column
	ColumnDefinition new_column;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);

private:
	explicit AddColumnInfo(ColumnDefinition new_column);
};

//===--------------------------------------------------------------------===//
// AddFieldInfo
//===--------------------------------------------------------------------===//
struct AddFieldInfo : public AlterTableInfo {
	AddFieldInfo(const AlterEntryData &data, std::vector<Identifier> column_path, ColumnDefinition new_field,
	             bool if_field_not_exists);
	~AddFieldInfo() override;

	//! Whether or not an error should be thrown if the field does not exist.
	bool if_field_not_exists;
	//! Path to source field.
	std::vector<Identifier> column_path;
	//! New field to add.
	ColumnDefinition new_field;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	Identifier GetColumnName() const override {
		return column_path[0];
	}

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);

private:
	explicit AddFieldInfo(ColumnDefinition new_column);
};

//===--------------------------------------------------------------------===//
// RemoveColumnInfo
//===--------------------------------------------------------------------===//
struct RemoveColumnInfo : public AlterTableInfo {
	RemoveColumnInfo(const AlterEntryData &data, std::string removed_column, bool if_column_exists, bool cascade);
	~RemoveColumnInfo() override;

	//! Whether or not an error should be thrown if the column does not exist
	bool if_column_exists;
	//! Whether or not the column should be removed if a dependency conflict arises (used by GENERATED columns)
	bool cascade;
	//! The column to remove
	Identifier removed_column;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);
	Identifier GetColumnName() const override {
		return removed_column;
	}

private:
	RemoveColumnInfo();
};

//===--------------------------------------------------------------------===//
// RemoveFieldInfo
//===--------------------------------------------------------------------===//
struct RemoveFieldInfo : public AlterTableInfo {
	RemoveFieldInfo(const AlterEntryData &data, std::vector<Identifier> column_path, bool if_column_exists, bool cascade);
	~RemoveFieldInfo() override;

	//! Whether or not an error should be thrown if the column does not exist.
	bool if_column_exists;
	//! Whether or not the column should be removed if a dependency conflict arises (used by GENERATED columns).
	bool cascade;
	//! Path to source field.
	std::vector<Identifier> column_path;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	Identifier GetColumnName() const override {
		return column_path[0];
	}

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);

private:
	RemoveFieldInfo();
};
//===--------------------------------------------------------------------===//
// ChangeColumnTypeInfo
//===--------------------------------------------------------------------===//
struct ChangeColumnTypeInfo : public AlterTableInfo {
	ChangeColumnTypeInfo(const AlterEntryData &data, std::vector<Identifier> column_path, LogicalType target_type,
	                     std::unique_ptr<ParsedExpression> expression, idx_t catalog_oid_p = 0);
	~ChangeColumnTypeInfo() override;

	//! Path to the column to alter, e.g. ["s", "a"] for "s.a"
	std::vector<Identifier> column_path;
	//! The target type of the column
	LogicalType target_type;
	//! The expression used for data conversion
	std::unique_ptr<ParsedExpression> expression;
	idx_t catalog_oid = 0;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);
	Identifier GetColumnName() const override {
		return column_path[0];
	}

private:
	ChangeColumnTypeInfo();
};

//===--------------------------------------------------------------------===//
// SetDefaultInfo
//===--------------------------------------------------------------------===//
struct SetDefaultInfo : public AlterTableInfo {
	SetDefaultInfo(const AlterEntryData &data, std::vector<Identifier> column_path,
	               std::unique_ptr<ParsedExpression> new_default);
	~SetDefaultInfo() override;

	//! Path to the column to alter, e.g. ["s", "a"] for "s.a"
	std::vector<Identifier> column_path;
	//! The expression used for data conversion
	std::unique_ptr<ParsedExpression> expression;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);

private:
	SetDefaultInfo();
};

//===--------------------------------------------------------------------===//
// AlterForeignKeyInfo
//===--------------------------------------------------------------------===//
struct AlterForeignKeyInfo : public AlterTableInfo {
	AlterForeignKeyInfo(const AlterEntryData &data, Identifier fk_table, std::vector<Identifier> pk_columns,
	                    std::vector<Identifier> fk_columns, std::vector<PhysicalIndex> pk_keys, std::vector<PhysicalIndex> fk_keys,
	                    AlterForeignKeyType type);
	~AlterForeignKeyInfo() override;

	AlterForeignKeyType type;
	Identifier fk_table;
	std::vector<Identifier> pk_columns;
	std::vector<Identifier> fk_columns;
	std::vector<PhysicalIndex> pk_keys;
	std::vector<PhysicalIndex> fk_keys;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);

private:
	AlterForeignKeyInfo();
};

//===--------------------------------------------------------------------===//
// SetNotNullInfo
//===--------------------------------------------------------------------===//
struct SetNotNullInfo : public AlterTableInfo {
	SetNotNullInfo(const AlterEntryData &data, std::vector<Identifier> column_path);
	~SetNotNullInfo() override;

	//! Path to the column to alter, e.g. ["s", "a"] for "s.a"
	std::vector<Identifier> column_path;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);

private:
	SetNotNullInfo();
};

//===--------------------------------------------------------------------===//
// SetColumnCompressionInfo
//===--------------------------------------------------------------------===//
struct SetColumnCompressionInfo : public AlterTableInfo {
	SetColumnCompressionInfo(const AlterEntryData &data, Identifier column_name, CompressionType compression_type,
	                         uint8_t compression_level);
	~SetColumnCompressionInfo() override;

	CompressionType compression_type;
	uint8_t compression_level;
	Identifier column_name;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);

private:
	SetColumnCompressionInfo();
};

//===--------------------------------------------------------------------===//
// DropNotNullInfo
//===--------------------------------------------------------------------===//
struct DropNotNullInfo : public AlterTableInfo {
	DropNotNullInfo(const AlterEntryData &data, std::vector<Identifier> column_path);
	~DropNotNullInfo() override;

	//! Path to the column to alter, e.g. ["s", "a"] for "s.a"
	std::vector<Identifier> column_path;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);

private:
	DropNotNullInfo();
};

//===--------------------------------------------------------------------===//
// Alter View
//===--------------------------------------------------------------------===//
enum class AlterViewType : uint8_t { INVALID = 0, RENAME_VIEW = 1 };

struct AlterViewInfo : public AlterInfo {
	AlterViewInfo(AlterViewType type, const AlterEntryData &data);
	~AlterViewInfo() override;

	AlterViewType alter_view_type;

public:
	CatalogType GetCatalogType() const override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterInfo> Deserialize(Deserializer &deserializer);

protected:
	explicit AlterViewInfo(AlterViewType type);
};

//===--------------------------------------------------------------------===//
// RenameViewInfo
//===--------------------------------------------------------------------===//
struct RenameViewInfo : public AlterViewInfo {
	RenameViewInfo(const AlterEntryData &data, Identifier new_name);
	~RenameViewInfo() override;

	//! Relation new name
	Identifier new_view_name;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	optional_ptr<const Identifier> GetNewName() const override {
		return &new_view_name;
	}
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterViewInfo> Deserialize(Deserializer &deserializer);

private:
	RenameViewInfo();
};

//===--------------------------------------------------------------------===//
// AlterIndexInfo
//===--------------------------------------------------------------------===//
enum class AlterIndexType : uint8_t { INVALID = 0, SET_INDEX_OPTIONS = 1, RESET_INDEX_OPTIONS = 2, RENAME_INDEX = 3 };

struct AlterIndexInfo : public AlterInfo {
	AlterIndexInfo(AlterIndexType type, const AlterEntryData &data);
	~AlterIndexInfo() override;

	AlterIndexType alter_index_type;

public:
	CatalogType GetCatalogType() const override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterInfo> Deserialize(Deserializer &deserializer);

protected:
	explicit AlterIndexInfo(AlterIndexType type);
};

//===--------------------------------------------------------------------===//
// SetIndexOptionsInfo
//===--------------------------------------------------------------------===//
struct SetIndexOptionsInfo : public AlterIndexInfo {
	SetIndexOptionsInfo(const AlterEntryData &data, case_insensitive_map_t<Value> options);
	~SetIndexOptionsInfo() override;

	case_insensitive_map_t<Value> options;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterIndexInfo> Deserialize(Deserializer &deserializer);

private:
	SetIndexOptionsInfo();
};

//===--------------------------------------------------------------------===//
// ResetIndexOptionsInfo
//===--------------------------------------------------------------------===//
struct ResetIndexOptionsInfo : public AlterIndexInfo {
	ResetIndexOptionsInfo(const AlterEntryData &data, identifier_set_t options);
	~ResetIndexOptionsInfo() override;

	identifier_set_t options;
	case_insensitive_map_t<Value> values;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterIndexInfo> Deserialize(Deserializer &deserializer);

private:
	ResetIndexOptionsInfo();
};

struct RenameIndexInfo : public RenameEntryInfo<RenameIndexInfo, AlterIndexInfo, AlterIndexType::RENAME_INDEX> {
	using RenameEntryInfo::RenameEntryInfo;

public:
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterIndexInfo> Deserialize(Deserializer &deserializer);

private:
	RenameIndexInfo() = default;
};

//===--------------------------------------------------------------------===//
// AddConstraintInfo
//===--------------------------------------------------------------------===//
struct AddConstraintInfo : public AlterTableInfo {
	AddConstraintInfo(const AlterEntryData &data, std::unique_ptr<Constraint> constraint);
	~AddConstraintInfo() override;

	//! The constraint to add.
	std::unique_ptr<Constraint> constraint;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);

private:
	AddConstraintInfo();
};

//===--------------------------------------------------------------------===//
// DropConstraintInfo
//===--------------------------------------------------------------------===//
struct DropConstraintInfo : public AlterTableInfo {
	DropConstraintInfo(AlterEntryData data, std::string constraint_name, bool if_constraint_not_found, bool cascade);
	~DropConstraintInfo() override;

	//! Whether or not an error should be thrown if the constraint does not exist
	bool if_constraint_not_found;
	//! Whether or not to cascade
	bool cascade;
	//! The constraint to drop
	std::string constraint_name;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);

private:
	DropConstraintInfo();
};

//===--------------------------------------------------------------------===//
// RenameConstraintInfo
//===--------------------------------------------------------------------===//
struct RenameConstraintInfo : public AlterTableInfo {
	RenameConstraintInfo(const AlterEntryData &data, std::string old_name, std::string new_name);
	~RenameConstraintInfo() override;

	//! Constraint old name
	std::string old_name;
	//! Constraint new name
	std::string new_name;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);

private:
	RenameConstraintInfo();
};

//===--------------------------------------------------------------------===//
// SetTriggerFiringInfo
//===--------------------------------------------------------------------===//
struct SetTriggerFiringInfo : public AlterTableInfo {
	SetTriggerFiringInfo(const AlterEntryData &data, Identifier trigger_name, TriggerFiring firing);
	~SetTriggerFiringInfo() override;

	TriggerFiring firing;
	//! The trigger to change, or every trigger of the table when empty
	Identifier trigger_name;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);

private:
	SetTriggerFiringInfo();
};

//===--------------------------------------------------------------------===//
// SetPartitionedByInfo
//===--------------------------------------------------------------------===//
struct SetPartitionedByInfo : public AlterTableInfo {
	SetPartitionedByInfo(const AlterEntryData &data, std::vector<std::unique_ptr<ParsedExpression>> partition_keys);
	~SetPartitionedByInfo() override;

	//! The partition keys
	std::vector<std::unique_ptr<ParsedExpression>> partition_keys;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);

private:
	SetPartitionedByInfo();
};

//===--------------------------------------------------------------------===//
// SetSortedByInfo
//===--------------------------------------------------------------------===//
struct SetSortedByInfo : public AlterTableInfo {
	SetSortedByInfo(const AlterEntryData &data, std::vector<OrderByNode> orders);
	~SetSortedByInfo() override;

	//! The sort keys
	std::vector<OrderByNode> orders;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);

private:
	SetSortedByInfo();
};

//===--------------------------------------------------------------------===//
// SetOptionsInfo
//===--------------------------------------------------------------------===//
struct SetTableOptionsInfo : public AlterTableInfo {
	SetTableOptionsInfo(const AlterEntryData &data, case_insensitive_map_t<std::unique_ptr<ParsedExpression>> table_options);
	~SetTableOptionsInfo() override;

	case_insensitive_map_t<std::unique_ptr<ParsedExpression>> table_options;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);

private:
	SetTableOptionsInfo();
};

//===--------------------------------------------------------------------===//
// ResetOptionsInfo
//===--------------------------------------------------------------------===//
struct ResetTableOptionsInfo : public AlterTableInfo {
	ResetTableOptionsInfo(const AlterEntryData &data, identifier_set_t table_options);
	~ResetTableOptionsInfo() override;

	identifier_set_t table_options;
	case_insensitive_map_t<Value> values;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterTableInfo> Deserialize(Deserializer &deserializer);

private:
	ResetTableOptionsInfo();
};

} // namespace duckdb
