#include "iresearch/catalog/catalog_entry.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/standard_entry.hpp"
#include "iresearch/common/serializer/binary_deserializer.hpp"
#include "iresearch/common/serializer/binary_serializer.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/create_info.hpp"

namespace duckdb {

CatalogEntry::CatalogEntry(CatalogType type, Identifier name_p, idx_t oid)
    : oid(oid), type(type), set(nullptr), name(std::move(name_p)), deleted(false), temporary(false), internal(false),
      previous_version(nullptr), parent(nullptr) {
}

static idx_t AssignOid(Catalog &catalog, idx_t oid) {
	auto &manager = catalog.GetDatabase().GetDatabaseManager();
	if (oid) {
		return manager.ClaimOid(oid);
	}
	return catalog.IsSystemCatalog() ? manager.NextSystemOid() : manager.NextOid();
}

idx_t CatalogEntry::AssignPostgresOid(Catalog &catalog, bool internal, idx_t oid, idx_t count) {
	auto &manager = catalog.GetDatabase().GetDatabaseManager();
	if (oid) {
		return manager.ClaimOid(oid);
	}
	if (internal || catalog.Compatibility() != SqlCompatibility::POSTGRES) {
		return 0;
	}
	return manager.NextOid(count) + count - 1;
}

CatalogEntry::CatalogEntry(CatalogType type, Catalog &catalog, Identifier name_p, idx_t oid)
    : CatalogEntry(type, std::move(name_p), AssignOid(catalog, oid)) {
}

CatalogEntry::~CatalogEntry() {
}

void CatalogEntry::SetAsRoot(optional_ptr<CatalogTransaction> transaction, optional_ptr<CatalogEntry> previous) {
}

// LCOV_EXCL_START
unique_ptr<CatalogEntry> CatalogEntry::AlterEntry(ClientContext &context, AlterInfo &info) {
	if (info.type == AlterType::ALTER_PERMISSIONS) {
		auto result = Copy(context);
		result->permissions = permissions;
		info.Cast<AlterPermissionsInfo>().ApplyTo(result->permissions, type, nullptr);
		return result;
	}
	if (auto new_name = info.GetNewName()) {
		auto result = Copy(context);
		result->name = *new_name;
		return result;
	}
	if (auto new_schema = info.GetNewSchema()) {
		return Cast<StandardEntry>().CopyToSchema(context, *new_schema);
	}
	if (info.type == AlterType::SET_COMMENT) {
		auto result = Copy(context);
		result->comment = info.Cast<SetCommentInfo>().comment_value;
		return result;
	}
	throw InternalException("Unsupported alter type for catalog entry!");
}

unique_ptr<CatalogEntry> CatalogEntry::AlterEntry(CatalogTransaction transaction, AlterInfo &info) {
	if (!transaction.context) {
		throw InternalException("Cannot AlterEntry without client context");
	}
	return AlterEntry(*transaction.context, info);
}

void CatalogEntry::UndoAlter(ClientContext &context, AlterInfo &info) {
}

unique_ptr<CatalogEntry> CatalogEntry::Copy(ClientContext &context) const {
	throw InternalException("Unsupported copy type for catalog entry!");
}

vector<idx_t> CatalogEntry::GetSubObjectOids() const {
	return {};
}

unique_ptr<CreateInfo> CatalogEntry::GetInfo() const {
	throw InternalException("Unsupported type for CatalogEntry::GetInfo!");
}

unique_ptr<CreateInfo> CatalogEntry::GetInfo(CatalogTransaction transaction) const {
	return GetInfo();
}

string CatalogEntry::ToSQL() const {
	throw InternalException({{"catalog_type", CatalogTypeToString(type)}}, "Unsupported catalog type for ToSQL()");
}

void CatalogEntry::SetChild(unique_ptr<CatalogEntry> child_p) {
	child = std::move(child_p);
	if (child) {
		child->parent.store(this);
	}
}

unique_ptr<CatalogEntry> CatalogEntry::TakeChild() {
	if (child) {
		child->parent.store(nullptr);
	}
	return std::move(child);
}

bool CatalogEntry::HasChild() const {
	return child != nullptr;
}
bool CatalogEntry::HasParent() const {
	return parent.load() != nullptr;
}

CatalogEntry &CatalogEntry::Child() {
	return *child;
}

CatalogEntry &CatalogEntry::Parent() {
	return *parent.load();
}

const CatalogEntry &CatalogEntry::Parent() const {
	return *parent.load();
}

Catalog &CatalogEntry::ParentCatalog() {
	throw InternalException("CatalogEntry::ParentCatalog called on catalog entry without catalog");
}

const Catalog &CatalogEntry::ParentCatalog() const {
	throw InternalException("CatalogEntry::ParentCatalog called on catalog entry without catalog");
}

Identifier CatalogEntry::ParentSchemaName() const {
	throw InternalException("CatalogEntry::ParentSchemaName called on catalog entry without schema");
}

Identifier CatalogEntry::ParentSchemaName(CatalogTransaction transaction) const {
	return ParentSchemaName();
}

vector<Identifier> CatalogEntry::ParentSchemaPath() const {
	throw InternalException("CatalogEntry::ParentSchemaPath called on catalog entry without schema");
}

vector<Identifier> CatalogEntry::ParentSchemaPath(CatalogTransaction transaction) const {
	return ParentSchemaPath();
}

SchemaCatalogEntry &CatalogEntry::ParentSchema(CatalogTransaction transaction) const {
	throw InternalException("CatalogEntry::ParentSchema called on catalog entry without schema");
}
// LCOV_EXCL_STOP

SchemaCatalogEntry &CatalogEntry::ParentSchema(ClientContext &context) const {
	auto &catalog = const_cast<CatalogEntry &>(*this).ParentCatalog();
	return ParentSchema(catalog.GetCatalogTransaction(context));
}

idx_t CatalogEntry::ParentSchemaOid() const {
	return 0;
}

unique_ptr<CreateInfo> CatalogEntry::GetSerializedInfo() const {
	auto info = GetInfo();
	info->permissions = permissions;
	info->oid = oid;
	info->schema_oid = ParentSchemaOid();
	return info;
}

void CatalogEntry::Serialize(Serializer &serializer) const {
	GetSerializedInfo()->Serialize(serializer);
}

unique_ptr<CreateInfo> CatalogEntry::Deserialize(Deserializer &deserializer) {
	return CreateInfo::Deserialize(deserializer);
}

void CatalogEntry::Verify(Catalog &catalog_p) {
}

void CatalogEntry::Rollback(CatalogEntry &prev_entry) {
}

bool CatalogEntry::CreatedObject(const CatalogEntry &prev_entry) {
	return prev_entry.type == CatalogType::INVALID || prev_entry.type == CatalogType::DELETED_ENTRY;
}

void CatalogEntry::BeforeDrop(CatalogTransaction transaction) {
}

void CatalogEntry::OnDrop() {
}

optional_idx CatalogEntry::GetDataVersion(ClientContext &context) const {
	return optional_idx();
}

optional_idx CatalogEntry::GetLayoutVersion(ClientContext &context) const {
	return optional_idx();
}

InCatalogEntry::InCatalogEntry(CatalogType type, Catalog &catalog, Identifier name, idx_t oid)
    : CatalogEntry(type, catalog, std::move(name), oid), catalog(catalog) {
}

InCatalogEntry::~InCatalogEntry() {
}

void InCatalogEntry::Verify(Catalog &catalog_p) {
	D_ASSERT(&catalog_p == &catalog);
}
} // namespace duckdb
