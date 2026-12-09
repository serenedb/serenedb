//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/enums/catalog_type.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/catalog/dependency_list.hpp"
#include "iresearch/catalog/acl.hpp"
#include "iresearch/common/atomic.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/exception/catalog_exception.hpp"
#include "iresearch/common/types/value.hpp"
#include <memory>

namespace duckdb {

class Catalog;
class CatalogSet;
class ClientContext;
class Deserializer;
class SchemaCatalogEntry;
class Serializer;
class Value;

struct AlterInfo;
struct CatalogTransaction;
struct CreateInfo;

//! Abstract base class of an entry in the catalog
class CatalogEntry {
public:
	CatalogEntry(CatalogType type, Catalog &catalog, Identifier name, idx_t oid = 0);
	CatalogEntry(CatalogType type, Identifier name, idx_t oid);
	virtual ~CatalogEntry();

	static idx_t AssignPostgresOid(Catalog &catalog, bool internal, idx_t oid, idx_t count);

	//! The oid of the entry
	idx_t oid;
	//! The type of this catalog entry
	CatalogType type;
	//! Reference to the catalog set this entry is stored in
	optional_ptr<CatalogSet> set;
	//! The name of the entry
	Identifier name;
	//! Whether or not the object is deleted
	bool deleted;
	//! Whether or not the object is temporary and should not be added to the WAL
	bool temporary;
	//! Whether or not the entry is an internal entry (cannot be deleted, not dumped, etc)
	bool internal;
	//! The name of the extension that registered this entry (empty for core entries)
	Identifier extension_name;
	//! Timestamp at which the catalog entry was created
	atomic<transaction_t> timestamp;
	atomic<CatalogEntry *> previous_version;
	//! (optional) comment on this entry
	Value comment;
	//! (optional) extra data associated with this entry
	InsertionOrderPreservingMap<string> tags;
	//! Ownership and grants; core carries them, the access-control layer reads them
	Permissions permissions;

private:
	//! Child entry
	unique_ptr<CatalogEntry> child;
	//! Parent entry (the node that dependents_map this node)
	atomic<CatalogEntry *> parent;

public:
	virtual unique_ptr<CatalogEntry> AlterEntry(ClientContext &context, AlterInfo &info);
	virtual unique_ptr<CatalogEntry> AlterEntry(CatalogTransaction transaction, AlterInfo &info);
	virtual void UndoAlter(ClientContext &context, AlterInfo &info);
	virtual void Rollback(CatalogEntry &prev_entry);
	static bool CreatedObject(const CatalogEntry &prev_entry);
	//! Called by the statement that drops this entry, before the drop is installed
	virtual void BeforeDrop(CatalogTransaction transaction);
	virtual void OnDrop();

	virtual optional_idx GetDataVersion(ClientContext &context) const;
	virtual optional_idx GetLayoutVersion(ClientContext &context) const;

	virtual unique_ptr<CatalogEntry> Copy(ClientContext &context) const;
	virtual vector<idx_t> GetSubObjectOids() const;

	virtual unique_ptr<CreateInfo> GetInfo() const;
	virtual unique_ptr<CreateInfo> GetInfo(CatalogTransaction transaction) const;
	unique_ptr<CreateInfo> GetSerializedInfo() const;

	//! Sets the CatalogEntry as the new root entry (i.e. the newest entry)
	virtual void SetAsRoot(optional_ptr<CatalogTransaction> transaction, optional_ptr<CatalogEntry> previous);

	//! Convert the catalog entry to a SQL string that can be used to re-construct the catalog entry
	virtual string ToSQL() const;

	virtual Catalog &ParentCatalog();
	virtual const Catalog &ParentCatalog() const;
	virtual Identifier ParentSchemaName() const;
	virtual Identifier ParentSchemaName(CatalogTransaction transaction) const;
	virtual vector<Identifier> ParentSchemaPath() const;
	virtual vector<Identifier> ParentSchemaPath(CatalogTransaction transaction) const;
	virtual idx_t ParentSchemaOid() const;
	virtual SchemaCatalogEntry &ParentSchema(CatalogTransaction transaction) const;
	SchemaCatalogEntry &ParentSchema(ClientContext &context) const;

	virtual void Verify(Catalog &catalog);

	void Serialize(Serializer &serializer) const;
	static unique_ptr<CreateInfo> Deserialize(Deserializer &deserializer);

public:
	void SetChild(unique_ptr<CatalogEntry> child);
	unique_ptr<CatalogEntry> TakeChild();
	bool HasChild() const;
	bool HasParent() const;
	CatalogEntry &Child();
	CatalogEntry &Parent();
	const CatalogEntry &Parent() const;

public:
	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}
};

class InCatalogEntry : public CatalogEntry {
public:
	InCatalogEntry(CatalogType type, Catalog &catalog, Identifier name, idx_t oid = 0);
	~InCatalogEntry() override;

	//! The catalog the entry belongs to
	Catalog &catalog;
	//! The dependencies of the entry, can be empty
	LogicalDependencyList dependencies;

public:
	Catalog &ParentCatalog() override {
		return catalog;
	}
	const Catalog &ParentCatalog() const override {
		return catalog;
	}

	void Verify(Catalog &catalog) override;
};

} // namespace duckdb
