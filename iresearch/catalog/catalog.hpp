//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/acl.hpp"
#include "iresearch/catalog/catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/index_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry_map.hpp"
#include "iresearch/catalog/catalog_transaction.hpp"
#include "iresearch/catalog/role_graph.hpp"
#include "iresearch/common/atomic.hpp"
#include "iresearch/common/enums/catalog_lookup_behavior.hpp"
#include "iresearch/common/enums/on_entry_not_found.hpp"
#include "iresearch/common/enums/sql_compatibility.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/exception/catalog_exception.hpp"
#include "iresearch/common/map.hpp"
#include "iresearch/common/mutex.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/reference_map.hpp"
#include "iresearch/parser/column_definition.hpp"
#include "iresearch/parser/query_error_context.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/catalog/entry_lookup_info.hpp"
#include "iresearch/common/types/string.hpp"
#include "iresearch/parser/parsed_data/alter_subscription_info.hpp"
#include "iresearch/parser/parsed_data/create_info.hpp"
#include "iresearch/parser/parsed_data/create_subscription_info.hpp"
#include "iresearch/storage/storage_index.hpp"
#include "iresearch/storage/table/row_group_collection.hpp"
#include "iresearch/storage/table/table_index_list.hpp"
#include "iresearch/storage/write_ahead_log.hpp"
#include "iresearch/transaction/duck_transaction.hpp"

#include <absl/functional/function_ref.h>
#include <functional>

namespace duckdb {
struct AttachOptions;
struct CreateSchemaInfo;
struct DropInfo;
struct BoundCreateTableInfo;
struct AlterTableInfo;
struct AlterSchemaInfo;
struct CreateTableFunctionInfo;
struct CreateCopyFunctionInfo;
struct CreatePragmaFunctionInfo;
struct CreateFunctionInfo;
struct CreateViewInfo;
struct CreateSequenceInfo;
struct CreateJobInfo;
struct CreateTokenizerInfo;
struct CreateRoleInfo;
struct CreateDatabaseInfo;
struct CreateForeignServerInfo;
struct CreateTablespaceInfo;
struct CreateCollationInfo;
struct CreateCoordinateSystemInfo;
struct CreateIndexInfo;
struct CreateTypeInfo;
struct CreateTableInfo;
struct DatabaseSize;
struct MetadataBlockInfo;

class AttachedDatabase;
class ClientContext;
class QueryContext;
class StorageManager;
class Transaction;

class AggregateFunctionCatalogEntry;
class CollateCatalogEntry;
class SchemaCatalogEntry;
class TableCatalogEntry;
class ViewCatalogEntry;
class SequenceCatalogEntry;
class TableFunctionCatalogEntry;
class CopyFunctionCatalogEntry;
class PragmaFunctionCatalogEntry;
class CatalogSet;
class DatabaseInstance;
class DependencyManager;

struct CatalogLookup;
struct SequenceValue;
struct CatalogEntryLookup;
struct SimilarCatalogEntry;

class Binder;
class LogicalOperator;
class LogicalMergeInto;
class PhysicalOperator;
class PhysicalPlanGenerator;
class LogicalCreateIndex;
class LogicalCreateTable;
class LogicalInsert;
class LogicalDelete;
class LogicalUpdate;
class CreateStatement;
class CatalogEntryRetriever;
class QueryNode;
class SQLStatement;

//! Per-capability opt-in for remote catalogs. Each value gates a specific dispatch path or
//! engine-wide accommodation:
//!  - IS_REMOTE: this catalog represents data hosted on a remote server. Drives generic
//!    accommodations (e.g. CheckAmbiguousCatalogOrSchema skips schema lookups, database_manager
//!    counts attached remote catalogs).
//!  - EXECUTE_QUERY_NODE: `RemoteExecute(QueryNode)` is implemented; the RemotePushdownOptimizer
//!    may push down structured queries to this catalog.
//!  - EXECUTE_STATEMENT: `RemoteExecute(SQLStatement)` is implemented; the RemotePushdownOptimizer
//!    may push down non-query statements (DDL) to this catalog.
//!  - CONNECT: `RemoteExecute(string)` is implemented; the CONNECT chokepoint may route raw SQL
//!    to this catalog.
enum class RemoteCapability : uint8_t {
	IS_REMOTE,
	EXECUTE_QUERY_NODE,
	EXECUTE_STATEMENT,
	CONNECT,
};

struct ConflictReplace {
	bool in_place = false;
	bool exact_key = false;
};

//! The Catalog object represents the catalog of the database.
class Catalog {
public:
	explicit Catalog(AttachedDatabase &db);
	virtual ~Catalog();

public:
	//! Get the SystemCatalog from the ClientContext
	DUCKDB_API static Catalog &GetSystemCatalog(ClientContext &context);
	//! Get the SystemCatalog from the DatabaseInstance
	DUCKDB_API static Catalog &GetSystemCatalog(DatabaseInstance &db);
	//! Get the specified Catalog from the ClientContext
	DUCKDB_API static Catalog &GetCatalog(ClientContext &context, const Identifier &catalog_name);
	//! Get the specified Catalog from the ClientContext
	DUCKDB_API static Catalog &GetCatalog(CatalogEntryRetriever &retriever, const Identifier &catalog_name);
	//! Get the specified Catalog from the DatabaseInstance
	DUCKDB_API static Catalog &GetCatalog(DatabaseInstance &db, const Identifier &catalog_name);
	//! Gets the specified Catalog from the database if it exists
	DUCKDB_API static optional_ptr<Catalog> GetCatalogEntry(ClientContext &context, const Identifier &catalog_name);
	//! Gets the specified Catalog from the database if it exists
	DUCKDB_API static optional_ptr<Catalog> GetCatalogEntry(CatalogEntryRetriever &retriever,
	                                                        const Identifier &catalog_name);
	//! Get the specific Catalog from the AttachedDatabase
	DUCKDB_API static Catalog &GetCatalog(AttachedDatabase &db);
	DUCKDB_API static Catalog &GetDDLCatalog(ClientContext &context, CatalogType type, const Identifier &catalog_name);

	DUCKDB_API AttachedDatabase &GetAttached();
	DUCKDB_API const AttachedDatabase &GetAttached() const;
	DUCKDB_API DatabaseInstance &GetDatabase();

	virtual bool IsDuckCatalog() {
		return false;
	}

	virtual SqlCompatibility Compatibility() const {
		return SqlCompatibility::DUCK;
	}
	DUCKDB_API static SqlCompatibility DefaultCompatibility(ClientContext &context);
	bool IsCaseSensitive() const {
		return Compatibility() == SqlCompatibility::POSTGRES;
	}

	virtual bool LogsSequences() const {
		return false;
	}
	virtual void LogSequenceValue(const SequenceValue &value) {
	}
	virtual bool CrossCatalogDependencies() const {
		return false;
	}
	virtual bool VerifyColumnCompression(ClientContext &context, optional_ptr<StorageManager> storage_manager,
	                                     const CreateTableInfo &info, const ColumnDefinition &column,
	                                     const LogicalType &type) const;

	virtual void Initialize(bool load_builtin) = 0;
	virtual void Initialize(optional_ptr<ClientContext> context, bool load_builtin);
	virtual void FinalizeLoad(optional_ptr<ClientContext> context);

	bool IsSystemCatalog() const;
	bool IsTemporaryCatalog() const;

	//! Returns a version number that uniquely characterizes the current catalog snapshot.
	//! If there are transaction-local changes, the version returned is >= TRANSACTION_START, o.w. it is a simple number
	//! starting at 0 that is incremented at each commit that has had catalog changes.
	//! If the catalog does not support versioning, no index is returned.
	DUCKDB_API virtual optional_idx GetCatalogVersion(ClientContext &context) {
		return {}; // don't return anything by default
	}

	//! Returns the catalog name - based on how the catalog was attached
	DUCKDB_API const Identifier &GetName() const;
	DUCKDB_API idx_t GetOid();
	DUCKDB_API virtual string GetCatalogType() = 0;

	DUCKDB_API CatalogTransaction GetCatalogTransaction(ClientContext &context);

	//! Creates a schema in the catalog.
	DUCKDB_API virtual optional_ptr<CatalogEntry> CreateSchema(CatalogTransaction transaction,
	                                                           CreateSchemaInfo &info) = 0;
	DUCKDB_API optional_ptr<CatalogEntry> CreateSchema(ClientContext &context, CreateSchemaInfo &info);
	//! Creates a table in the catalog.
	DUCKDB_API optional_ptr<CatalogEntry> CreateTable(CatalogTransaction transaction, BoundCreateTableInfo &info);
	DUCKDB_API optional_ptr<CatalogEntry> CreateTable(ClientContext &context, BoundCreateTableInfo &info);
	//! Creates a table in the catalog.
	DUCKDB_API optional_ptr<CatalogEntry> CreateTable(ClientContext &context, unique_ptr<CreateTableInfo> info);
	//! Create a table function in the catalog
	DUCKDB_API optional_ptr<CatalogEntry> CreateTableFunction(CatalogTransaction transaction,
	                                                          CreateTableFunctionInfo &info);
	DUCKDB_API optional_ptr<CatalogEntry> CreateTableFunction(ClientContext &context, CreateTableFunctionInfo &info);
	// Kept for backwards compatibility
	DUCKDB_API optional_ptr<CatalogEntry> CreateTableFunction(ClientContext &context,
	                                                          optional_ptr<CreateTableFunctionInfo> info);
	//! Create a copy function in the catalog
	DUCKDB_API optional_ptr<CatalogEntry> CreateCopyFunction(CatalogTransaction transaction,
	                                                         CreateCopyFunctionInfo &info);
	DUCKDB_API optional_ptr<CatalogEntry> CreateCopyFunction(ClientContext &context, CreateCopyFunctionInfo &info);
	//! Create a pragma function in the catalog
	DUCKDB_API optional_ptr<CatalogEntry> CreatePragmaFunction(CatalogTransaction transaction,
	                                                           CreatePragmaFunctionInfo &info);
	DUCKDB_API optional_ptr<CatalogEntry> CreatePragmaFunction(ClientContext &context, CreatePragmaFunctionInfo &info);
	//! Create a scalar or aggregate function in the catalog
	DUCKDB_API optional_ptr<CatalogEntry> CreateFunction(CatalogTransaction transaction, CreateFunctionInfo &info);
	DUCKDB_API optional_ptr<CatalogEntry> CreateFunction(ClientContext &context, CreateFunctionInfo &info);
	//! Creates a table in the catalog.
	DUCKDB_API optional_ptr<CatalogEntry> CreateView(CatalogTransaction transaction, CreateViewInfo &info);
	DUCKDB_API optional_ptr<CatalogEntry> CreateView(ClientContext &context, CreateViewInfo &info);
	//! Creates a sequence in the catalog.
	DUCKDB_API optional_ptr<CatalogEntry> CreateSequence(CatalogTransaction transaction, CreateSequenceInfo &info);
	DUCKDB_API optional_ptr<CatalogEntry> CreateSequence(ClientContext &context, CreateSequenceInfo &info);
	DUCKDB_API optional_ptr<CatalogEntry> CreateJob(ClientContext &context, CreateJobInfo &info);
	DUCKDB_API optional_ptr<CatalogEntry> CreateTokenizer(ClientContext &context, CreateTokenizerInfo &info);
	DUCKDB_API virtual optional_ptr<CatalogEntry> CreateRole(CatalogTransaction transaction, CreateRoleInfo &info);
	DUCKDB_API virtual optional_ptr<CatalogEntry> CreateDatabase(CatalogTransaction transaction,
	                                                             CreateDatabaseInfo &info);
	DUCKDB_API virtual optional_ptr<CatalogEntry> CreateForeignServer(CatalogTransaction transaction,
	                                                                  CreateForeignServerInfo &info);
	DUCKDB_API virtual optional_ptr<CatalogEntry> CreateTablespace(CatalogTransaction transaction,
	                                                               CreateTablespaceInfo &info);
	DUCKDB_API virtual optional_ptr<CatalogEntry> CreateSubscription(CatalogTransaction transaction,
	                                                                 CreateSubscriptionInfo &info);
	DUCKDB_API virtual void DropRole(CatalogTransaction transaction, const DropInfo &info);
	DUCKDB_API virtual void DropDatabase(CatalogTransaction transaction, DropInfo &info);
	DUCKDB_API virtual void Scan(CatalogTransaction transaction, CatalogType type,
	                             const std::function<void(CatalogEntry &)> &callback);
	DUCKDB_API virtual optional_ptr<CatalogEntry> LookupOwner(CatalogTransaction transaction, idx_t oid);
	DUCKDB_API virtual optional_ptr<CatalogEntry> LookupEntry(CatalogTransaction transaction, CatalogType type,
	                                                          const Identifier &name);
	DUCKDB_API virtual void DropForeignServer(CatalogTransaction transaction, DropInfo &info);
	DUCKDB_API virtual void DropTablespace(CatalogTransaction transaction, DropInfo &info);
	DUCKDB_API virtual void DropSubscription(CatalogTransaction transaction, DropInfo &info);
	//! Creates a Enum in the catalog.
	DUCKDB_API optional_ptr<CatalogEntry> CreateType(CatalogTransaction transaction, CreateTypeInfo &info);
	DUCKDB_API optional_ptr<CatalogEntry> CreateType(ClientContext &context, CreateTypeInfo &info);
	//! Creates a collation in the catalog
	DUCKDB_API optional_ptr<CatalogEntry> CreateCollation(CatalogTransaction transaction, CreateCollationInfo &info);
	DUCKDB_API optional_ptr<CatalogEntry> CreateCollation(ClientContext &context, CreateCollationInfo &info);
	//! Creates a coordinate system in the catalog
	DUCKDB_API optional_ptr<CatalogEntry> CreateCoordinateSystem(CatalogTransaction transaction,
	                                                             CreateCoordinateSystemInfo &info);
	DUCKDB_API optional_ptr<CatalogEntry> CreateCoordinateSystem(ClientContext &context,
	                                                             CreateCoordinateSystemInfo &info);
	//! Creates an index in the catalog
	DUCKDB_API optional_ptr<CatalogEntry> CreateIndex(CatalogTransaction transaction, CreateIndexInfo &info);
	DUCKDB_API optional_ptr<CatalogEntry> CreateIndex(ClientContext &context, CreateIndexInfo &info);

	//! Creates a table in the catalog.
	DUCKDB_API optional_ptr<CatalogEntry> CreateTable(CatalogTransaction transaction, SchemaCatalogEntry &schema,
	                                                  BoundCreateTableInfo &info);
	//! Create a table function in the catalog
	DUCKDB_API optional_ptr<CatalogEntry>
	CreateTableFunction(CatalogTransaction transaction, SchemaCatalogEntry &schema, CreateTableFunctionInfo &info);
	//! Create a copy function in the catalog
	DUCKDB_API optional_ptr<CatalogEntry> CreateCopyFunction(CatalogTransaction transaction, SchemaCatalogEntry &schema,
	                                                         CreateCopyFunctionInfo &info);
	//! Create a pragma function in the catalog
	DUCKDB_API optional_ptr<CatalogEntry>
	CreatePragmaFunction(CatalogTransaction transaction, SchemaCatalogEntry &schema, CreatePragmaFunctionInfo &info);
	//! Create a scalar or aggregate function in the catalog
	DUCKDB_API optional_ptr<CatalogEntry> CreateFunction(CatalogTransaction transaction, SchemaCatalogEntry &schema,
	                                                     CreateFunctionInfo &info);
	//! Creates a view in the catalog
	DUCKDB_API optional_ptr<CatalogEntry> CreateView(CatalogTransaction transaction, SchemaCatalogEntry &schema,
	                                                 CreateViewInfo &info);
	//! Creates a table in the catalog.
	DUCKDB_API optional_ptr<CatalogEntry> CreateSequence(CatalogTransaction transaction, SchemaCatalogEntry &schema,
	                                                     CreateSequenceInfo &info);
	//! Creates a enum in the catalog.
	DUCKDB_API optional_ptr<CatalogEntry> CreateType(CatalogTransaction transaction, SchemaCatalogEntry &schema,
	                                                 CreateTypeInfo &info);
	//! Creates a collation in the catalog
	DUCKDB_API static optional_ptr<CatalogEntry> CreateCollation(CatalogTransaction transaction,
	                                                             SchemaCatalogEntry &schema, CreateCollationInfo &info);
	//! Creates a coordinate system in the catalog
	DUCKDB_API static optional_ptr<CatalogEntry> CreateCoordinateSystem(CatalogTransaction transaction,
	                                                                    SchemaCatalogEntry &schema,
	                                                                    CreateCoordinateSystemInfo &info);

	//! Drops an entry from the catalog
	DUCKDB_API void DropEntry(ClientContext &context, DropInfo &info);
	DUCKDB_API virtual void DropEntries(ClientContext &context, const catalog_entry_vector_t &entries,
	                                    catalog_entry_map_t<vector<DropInfo>> &drops);
	static bool InRelationNamespace(CatalogType type);

	DUCKDB_API virtual optional_ptr<SchemaCatalogEntry> LookupSchema(CatalogTransaction transaction,
	                                                                 const EntryLookupInfo &schema_lookup,
	                                                                 OnEntryNotFound if_not_found) = 0;

	//! Whether schema strings can denote nested paths as well as literal schema names.
	virtual bool SupportsNestedSchemas() const {
		return false;
	}
	//! Resolve a string schema argument, preferring an existing nested entry over a literal dotted schema.
	DUCKDB_API QualifiedName ResolveEntryName(ClientContext &context, const string &schema_arg,
	                                          const string &entry_name, CatalogType type = CatalogType::TABLE_ENTRY,
	                                          optional_ptr<BoundAtClause> at_clause = nullptr);
	//! Resolve a string schema argument, with the same literal-name fallback as ResolveEntryName.
	DUCKDB_API SchemaCatalogEntry &ResolveSchema(ClientContext &context, const string &schema_arg);

	//! Returns the schema object with the specified name, or throws an exception if it does not exist
	DUCKDB_API SchemaCatalogEntry &GetSchema(NoCheckTag, ClientContext &context, const EntryLookupInfo &schema_lookup);
	[[deprecated("Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] SchemaCatalogEntry &
	GetSchema(ClientContext &context, const EntryLookupInfo &schema_lookup) {
		return GetSchema(NoCheck, context, schema_lookup);
	}
	DUCKDB_API optional_ptr<SchemaCatalogEntry>
	GetSchema(NoCheckTag, ClientContext &context, const EntryLookupInfo &schema_lookup, OnEntryNotFound if_not_found);
	[[deprecated("Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] optional_ptr<SchemaCatalogEntry>
	GetSchema(ClientContext &context, const EntryLookupInfo &schema_lookup, OnEntryNotFound if_not_found) {
		return GetSchema(NoCheck, context, schema_lookup, if_not_found);
	}
	//! Overloadable method for giving warnings on ambiguous naming id.tab due to a database and schema with name id
	DUCKDB_API virtual bool CheckAmbiguousCatalogOrSchema(ClientContext &context, const Identifier &schema);

	DUCKDB_API SchemaCatalogEntry &GetSchema(NoCheckTag, ClientContext &context, const Identifier &schema);
	[[deprecated("Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] SchemaCatalogEntry &
	GetSchema(ClientContext &context, const Identifier &schema) {
		return GetSchema(NoCheck, context, schema);
	}
	DUCKDB_API SchemaCatalogEntry &GetSchema(NoCheckTag, CatalogTransaction transaction, const Identifier &schema);
	[[deprecated("Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] SchemaCatalogEntry &
	GetSchema(CatalogTransaction transaction, const Identifier &schema) {
		return GetSchema(NoCheck, transaction, schema);
	}
	DUCKDB_API SchemaCatalogEntry &GetSchema(NoCheckTag, CatalogTransaction transaction,
	                                         const EntryLookupInfo &schema_lookup);
	[[deprecated("Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] SchemaCatalogEntry &
	GetSchema(CatalogTransaction transaction, const EntryLookupInfo &schema_lookup) {
		return GetSchema(NoCheck, transaction, schema_lookup);
	}
	DUCKDB_API static CatalogEntryLookup FindSchema(CatalogEntryRetriever &retriever,
	                                                const EntryLookupInfo &schema_lookup, OnEntryNotFound if_not_found);
	DUCKDB_API optional_ptr<SchemaCatalogEntry> GetSchema(NoCheckTag, ClientContext &context, const Identifier &schema,
	                                                      OnEntryNotFound if_not_found);
	[[deprecated("Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] optional_ptr<SchemaCatalogEntry>
	GetSchema(ClientContext &context, const Identifier &schema, OnEntryNotFound if_not_found) {
		return GetSchema(NoCheck, context, schema, if_not_found);
	}
	DUCKDB_API optional_ptr<SchemaCatalogEntry> GetSchema(NoCheckTag, CatalogTransaction transaction,
	                                                      const Identifier &schema, OnEntryNotFound if_not_found);
	[[deprecated("Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] optional_ptr<SchemaCatalogEntry>
	GetSchema(CatalogTransaction transaction, const Identifier &schema, OnEntryNotFound if_not_found) {
		return GetSchema(NoCheck, transaction, schema, if_not_found);
	}
	//! Look up a (possibly nested) schema by its path (outermost first) in this catalog
	DUCKDB_API optional_ptr<SchemaCatalogEntry> GetSchema(NoCheckTag, CatalogTransaction transaction,
	                                                      const vector<Identifier> &schema_path,
	                                                      OnEntryNotFound if_not_found);
	[[deprecated("Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] optional_ptr<SchemaCatalogEntry>
	GetSchema(CatalogTransaction transaction, const vector<Identifier> &schema_path, OnEntryNotFound if_not_found) {
		return GetSchema(NoCheck, transaction, schema_path, if_not_found);
	}
	//! Resolve the (possibly nested) schema an entry lives in from its qualified name ([catalog, schema..., name])
	DUCKDB_API SchemaCatalogEntry &GetEntrySchema(NoCheckTag, CatalogTransaction transaction,
	                                              const QualifiedName &name);
	[[deprecated("Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] SchemaCatalogEntry &
	GetEntrySchema(CatalogTransaction transaction, const QualifiedName &name) {
		return GetEntrySchema(NoCheck, transaction, name);
	}
	DUCKDB_API static SchemaCatalogEntry &GetSchema(NoCheckTag, ClientContext &context, const Identifier &catalog_name,
	                                                const Identifier &schema);
	[[deprecated("Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] static SchemaCatalogEntry &
	GetSchema(ClientContext &context, const Identifier &catalog_name, const Identifier &schema) {
		return GetSchema(NoCheck, context, catalog_name, schema);
	}
	DUCKDB_API static optional_ptr<SchemaCatalogEntry> GetSchema(NoCheckTag, ClientContext &context,
	                                                             const Identifier &catalog_name,
	                                                             const Identifier &schema,
	                                                             OnEntryNotFound if_not_found);
	[[deprecated(
	    "Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] static optional_ptr<SchemaCatalogEntry>
	GetSchema(ClientContext &context, const Identifier &catalog_name, const Identifier &schema,
	          OnEntryNotFound if_not_found) {
		return GetSchema(NoCheck, context, catalog_name, schema, if_not_found);
	}
	//! Look up a (possibly nested) schema by its path (outermost first). A single-element path is the normal top-level
	//! lookup; deeper paths navigate the nested-schema chain.
	DUCKDB_API static optional_ptr<SchemaCatalogEntry> GetSchema(NoCheckTag, ClientContext &context,
	                                                             const Identifier &catalog_name,
	                                                             const vector<Identifier> &schema_path,
	                                                             OnEntryNotFound if_not_found);
	[[deprecated(
	    "Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] static optional_ptr<SchemaCatalogEntry>
	GetSchema(ClientContext &context, const Identifier &catalog_name, const vector<Identifier> &schema_path,
	          OnEntryNotFound if_not_found) {
		return GetSchema(NoCheck, context, catalog_name, schema_path, if_not_found);
	}
	DUCKDB_API static CatalogEntryLookup FindSchema(CatalogEntryRetriever &retriever, const Identifier &catalog_name,
	                                                const vector<Identifier> &schema_path,
	                                                OnEntryNotFound if_not_found);
	//! Scans all the schemas in the system one-by-one, invoking the callback for each entry
	DUCKDB_API virtual void ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) = 0;

	//! Gets the entry described by the (optionally catalog/schema-qualified) EntryLookupInfo. If the entry does not
	//! exist behavior depends on OnEntryNotFound
	DUCKDB_API static CatalogEntryLookup Find(CatalogEntryRetriever &retriever, const EntryLookupInfo &lookup_info,
	                                          OnEntryNotFound if_not_found);
	DUCKDB_API static optional_ptr<CatalogEntry>
	GetEntry(NoCheckTag, ClientContext &context, const EntryLookupInfo &lookup_info, OnEntryNotFound if_not_found);
	[[deprecated(
	    "Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] static optional_ptr<CatalogEntry>
	GetEntry(ClientContext &context, const EntryLookupInfo &lookup_info, OnEntryNotFound if_not_found) {
		return GetEntry(NoCheck, context, lookup_info, if_not_found);
	}
	DUCKDB_API static CatalogEntry &GetEntry(NoCheckTag, ClientContext &context, const EntryLookupInfo &lookup_info);
	[[deprecated("Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] static CatalogEntry &
	GetEntry(ClientContext &context, const EntryLookupInfo &lookup_info) {
		return GetEntry(NoCheck, context, lookup_info);
	}
	DUCKDB_API optional_ptr<CatalogEntry> GetEntry(NoCheckTag, ClientContext &context, CatalogType catalog_type,
	                                               const Identifier &schema, const Identifier &name,
	                                               OnEntryNotFound if_not_found,
	                                               QueryErrorContext error_context = QueryErrorContext());
	[[deprecated("Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] optional_ptr<CatalogEntry>
	GetEntry(ClientContext &context, CatalogType catalog_type, const Identifier &schema, const Identifier &name,
	         OnEntryNotFound if_not_found) {
		return GetEntry(NoCheck, context, catalog_type, schema, name, if_not_found);
	}

	template <class T>
	optional_ptr<T> GetEntry(NoCheckTag, ClientContext &context, const Identifier &schema_name, const Identifier &name,
	                         OnEntryNotFound if_not_found, QueryErrorContext error_context = QueryErrorContext()) {
		auto entry = GetEntry(NoCheck, context, T::Type, schema_name, name, if_not_found, error_context);
		if (!entry) {
			return nullptr;
		}
		if (entry->type != T::Type) {
			throw CatalogException(error_context, "%s is not an %s", name.GetIdentifierName(), T::Name);
		}
		return &entry->template Cast<T>();
	}
	template <class T>
	[[deprecated("Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] optional_ptr<T>
	GetEntry(ClientContext &context, const Identifier &schema_name, const Identifier &name,
	         OnEntryNotFound if_not_found, QueryErrorContext error_context = QueryErrorContext()) {
		return GetEntry<T>(NoCheck, context, schema_name, name, if_not_found, error_context);
	}

	template <class T>
	T &GetEntry(NoCheckTag, ClientContext &context, const Identifier &schema_name, const Identifier &name,
	            QueryErrorContext error_context = QueryErrorContext()) {
		return *GetEntry<T>(NoCheck, context, schema_name, name, OnEntryNotFound::THROW_EXCEPTION, error_context);
	}
	template <class T>
	[[deprecated("Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] T &
	GetEntry(ClientContext &context, const Identifier &schema_name, const Identifier &name,
	         QueryErrorContext error_context = QueryErrorContext()) {
		return GetEntry<T>(NoCheck, context, schema_name, name, error_context);
	}

	DUCKDB_API static optional_ptr<CatalogEntry> GetBuiltinEntry(ClientContext &context, CatalogType type,
	                                                             const Identifier &name, OnEntryNotFound if_not_found,
	                                                             QueryErrorContext error_context = QueryErrorContext());
	template <class T>
	static optional_ptr<T> GetBuiltinEntry(ClientContext &context, const Identifier &name, OnEntryNotFound if_not_found,
	                                       QueryErrorContext error_context = QueryErrorContext()) {
		auto entry = GetBuiltinEntry(context, T::Type, name, if_not_found, error_context);
		if (!entry) {
			return nullptr;
		}
		if (entry->type != T::Type) {
			throw CatalogException(error_context, "%s is not an %s", name.GetIdentifierName(), T::Name);
		}
		return &entry->template Cast<T>();
	}
	template <class T>
	static T &GetBuiltinEntry(ClientContext &context, const Identifier &name,
	                          QueryErrorContext error_context = QueryErrorContext()) {
		return *GetBuiltinEntry<T>(context, name, OnEntryNotFound::THROW_EXCEPTION, error_context);
	}
	DUCKDB_API static optional_ptr<CatalogEntry> GetBuiltinEntry(DatabaseInstance &db, CatalogType type,
	                                                             const Identifier &name);
	template <class T>
	static optional_ptr<T> GetBuiltinEntry(DatabaseInstance &db, const Identifier &name) {
		auto entry = GetBuiltinEntry(db, T::Type, name);
		return entry ? &entry->template Cast<T>() : nullptr;
	}

	//! Gets the "catalog.schema.name" entry of the specified type from a QualifiedName
	static CatalogEntry &GetEntry(NoCheckTag, ClientContext &context, CatalogType catalog_type,
	                              const QualifiedName &name);
	[[deprecated("Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] static CatalogEntry &
	GetEntry(ClientContext &context, CatalogType catalog_type, const QualifiedName &name) {
		return GetEntry(NoCheck, context, catalog_type, name);
	}
	CatalogEntry &GetEntry(NoCheckTag, ClientContext &context, CatalogType catalog_type, const Identifier &schema_name,
	                       const Identifier &name);
	[[deprecated("Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] CatalogEntry &
	GetEntry(ClientContext &context, CatalogType catalog_type, const Identifier &schema_name, const Identifier &name) {
		return GetEntry(NoCheck, context, catalog_type, schema_name, name);
	}

	//! Append a scalar or aggregate function to the catalog
	DUCKDB_API optional_ptr<CatalogEntry> AddFunction(ClientContext &context, CreateFunctionInfo &info);

	//! Alter an existing entry in the catalog.
	DUCKDB_API virtual void Alter(CatalogTransaction transaction, AlterInfo &info);
	DUCKDB_API void Alter(ClientContext &context, AlterInfo &info);

	virtual PhysicalOperator &PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner,
	                                            LogicalCreateTable &op, PhysicalOperator &plan) = 0;
	virtual PhysicalOperator &PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
	                                     optional_ptr<PhysicalOperator> plan) = 0;
	virtual PhysicalOperator &PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
	                                     PhysicalOperator &plan) = 0;
	virtual PhysicalOperator &PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op);
	virtual PhysicalOperator &PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
	                                     PhysicalOperator &plan) = 0;
	virtual PhysicalOperator &PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op);
	virtual PhysicalOperator &PlanMergeInto(ClientContext &context, PhysicalPlanGenerator &planner,
	                                        LogicalMergeInto &op, PhysicalOperator &plan);
	virtual unique_ptr<LogicalOperator> BindCreateIndex(Binder &binder, CreateStatement &stmt, TableCatalogEntry &table,
	                                                    unique_ptr<LogicalOperator> plan);
	virtual unique_ptr<LogicalOperator> BindCreateViewIndex(Binder &binder, CreateStatement &stmt,
	                                                        ViewCatalogEntry &view, unique_ptr<LogicalOperator> plan);
	virtual unique_ptr<LogicalOperator> BindAlterAddIndex(Binder &binder, TableCatalogEntry &table_entry,
	                                                      unique_ptr<LogicalOperator> plan,
	                                                      unique_ptr<CreateIndexInfo> create_info,
	                                                      unique_ptr<AlterTableInfo> alter_info);

	virtual DatabaseSize GetDatabaseSize(ClientContext &context) = 0;
	virtual vector<MetadataBlockInfo> GetMetadataInfo(ClientContext &context);

	virtual bool InMemory() = 0;
	virtual string GetDBPath() = 0;
	virtual bool SupportsTimeTravel() const {
		return false;
	}
	virtual bool SupportsMultipleDMLCTEs() const {
		return false;
	}
	virtual bool SupportsInsertOnConflict() const {
		return false;
	}
	virtual ConflictReplace GetConflictReplace(ClientContext &context, TableCatalogEntry &table,
	                                           const unordered_set<column_t> &key,
	                                           const vector<PhysicalIndex> &columns) {
		return {};
	}
	virtual bool IsEncrypted() const {
		return false;
	}
	virtual string GetEncryptionCipher() const {
		return string();
	}
	virtual ErrorData SupportsCreateTable(BoundCreateTableInfo &info);
	virtual ErrorData SupportsCreateSchema(CreateSchemaInfo &info);
	//! Alter a schema of this catalog (e.g. ALTER SCHEMA ... SET/RESET (<options>))
	virtual void AlterSchema(CatalogTransaction transaction, SchemaCatalogEntry &schema, AlterSchemaInfo &info);

	virtual bool Supports(RemoteCapability capability) const {
		return false;
	}
	virtual unique_ptr<TableRef> RemoteExecute(ClientContext &context, unique_ptr<QueryNode> node);
	//! Execute a full (non-query) statement remotely - the returned table ref yields the statement's result
	virtual unique_ptr<TableRef> RemoteExecute(ClientContext &context, unique_ptr<SQLStatement> statement);
	virtual unique_ptr<TableRef> RemoteExecute(ClientContext &context, const string &sql);
	virtual bool SupportsPushdown(const ParsedExpression &expression);
	virtual bool SupportsPushdown(const TableRef &ref);
	virtual bool SupportsPushdown(const QueryNode &node);
	virtual bool SupportsPushdown(const SQLStatement &statement);
	//! User-facing short identifier for this catalog (e.g. shown in the CLI prompt when CONNECT-ed).
	//! Defaults to the AttachedDatabase name (the AS alias). Remote catalogs override to expose
	//! backend-specific information — the URI for quack, host:port/dbname for postgres, etc.
	DUCKDB_API virtual string GetConnectDisplay();

	//! Whether or not this catalog should search a specific type with the standard priority
	DUCKDB_API virtual CatalogLookupBehavior CatalogTypeLookupRule(CatalogType type) const {
		return CatalogLookupBehavior::STANDARD;
	}

	//! Returns the default schema of the catalog, or nullopt if the catalog has no default schema.
	//! Catalogs without a default schema are never probed with an implicit schema for unqualified lookups.
	//! A returned value is always non-empty - an empty Identifier means "unspecified" elsewhere in the catalog.
	virtual optional<Identifier> GetDefaultSchema() const;

	//! The default table is used for `SELECT * FROM <catalog_name>;`
	//! FIXME: these should be virtual methods
	DUCKDB_API bool HasDefaultTable() const;
	DUCKDB_API void SetDefaultTable(const Identifier &schema, const Identifier &name);
	DUCKDB_API Identifier GetDefaultTable() const;
	DUCKDB_API Identifier GetDefaultTableSchema() const;

	//! Returns the dependency manager of this catalog - if the catalog has any
	virtual optional_ptr<DependencyManager> GetDependencyManager();
	virtual void ScanSubjects(CatalogTransaction transaction, CatalogEntry &entry,
	                          absl::FunctionRef<void(CatalogEntry &)> callback);
	virtual void ScanIndexes(ClientContext &context, const TableCatalogEntry &table,
	                         absl::FunctionRef<void(IndexCatalogEntry &)> callback);
	DUCKDB_API void AssignOwner(ClientContext &context, Permissions &permissions, CatalogType objtype,
	                            optional_ptr<SchemaCatalogEntry> schema, idx_t owner);
	virtual optional_ptr<CatalogEntry> PlacementTablespace(ClientContext &context, const CreateInfo &info,
	                                                       optional_ptr<const CatalogEntry> indexed);
	virtual void RequireSubscription(ClientContext &context, const RoleAccess &role,
	                                 const CreateSubscriptionInfo &info);
	virtual void RequireSubscription(ClientContext &context, const RoleAccess &role, CatalogEntry &subscription,
	                                 optional_ptr<const AlterSubscriptionInfo> alter);
	virtual catalog_entry_vector_t OwnedEntries(CatalogTransaction transaction, const CatalogEntry &owner);
	virtual optional_ptr<CatalogEntry> OwnerOf(CatalogTransaction transaction, CatalogEntry &owned);
	virtual void ScanOwned(CatalogTransaction transaction, const std::function<void(CatalogEntry &)> &callback);

	//! Whether attaching a catalog with the given path and attach options would be considered a conflict
	virtual bool HasConflictingAttachOptions(const string &path, const AttachOptions &options);

public:
	template <class T>
	static optional_ptr<T> GetEntry(NoCheckTag, ClientContext &context, const QualifiedName &name,
	                                OnEntryNotFound if_not_found,
	                                QueryErrorContext error_context = QueryErrorContext()) {
		EntryLookupInfo lookup_info(T::Type, name, error_context);
		auto entry = GetEntry(NoCheck, context, lookup_info, if_not_found);
		if (!entry) {
			return nullptr;
		}
		if (entry->type != T::Type) {
			throw CatalogException(error_context, "%s is not an %s", name.Name().GetIdentifierName(), T::Name);
		}
		return &entry->template Cast<T>();
	}
	template <class T>
	[[deprecated("Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] static optional_ptr<T>
	GetEntry(ClientContext &context, const QualifiedName &name, OnEntryNotFound if_not_found,
	         QueryErrorContext error_context = QueryErrorContext()) {
		return GetEntry<T>(NoCheck, context, name, if_not_found, error_context);
	}
	template <class T>
	static T &GetEntry(NoCheckTag, ClientContext &context, const QualifiedName &name,
	                   QueryErrorContext error_context = QueryErrorContext()) {
		auto entry = GetEntry<T>(NoCheck, context, name, OnEntryNotFound::THROW_EXCEPTION, error_context);
		return *entry;
	}
	template <class T>
	[[deprecated("Pass NoCheck, or look the name up through a CatalogEntryRetriever")]] static T &
	GetEntry(ClientContext &context, const QualifiedName &name, QueryErrorContext error_context = QueryErrorContext()) {
		return GetEntry<T>(NoCheck, context, name, error_context);
	}

	DUCKDB_API vector<reference<SchemaCatalogEntry>> GetSchemas(ClientContext &context);
	DUCKDB_API static vector<reference<SchemaCatalogEntry>> GetSchemas(ClientContext &context,
	                                                                   const string &catalog_name);
	DUCKDB_API static vector<reference<SchemaCatalogEntry>> GetSchemas(CatalogEntryRetriever &retriever,
	                                                                   const string &catalog_name);
	DUCKDB_API static vector<reference<SchemaCatalogEntry>>
	GetAllSchemas(const CatalogEntryRetriever &retriever, bool include_hidden = false,
	              const std::function<bool(AttachedDatabase &)> &needs_database = nullptr);
	DUCKDB_API static void ScanListedEntries(const CatalogEntryRetriever &retriever, SchemaCatalogEntry &schema,
	                                         CatalogType type, const std::function<void(CatalogEntry &)> &callback);

	static vector<reference<CatalogEntry>> GetAllEntries(const CatalogEntryRetriever &retriever,
	                                                     CatalogType catalog_type);

	virtual void Verify();

	static CatalogException UnrecognizedConfigurationError(ClientContext &context, const Identifier &name);

	//! Autoload the extension required for `configuration_name` or throw a CatalogException
	static String AutoloadExtensionByConfigName(ClientContext &context, const Identifier &configuration_name);
	//! Autoload the extension required for `function_name` or throw a CatalogException
	static bool AutoLoadExtensionByCatalogEntry(DatabaseInstance &db, CatalogType type, const Identifier &entry_name);
	DUCKDB_API static bool TryAutoLoad(ClientContext &context, const string &extension_name) noexcept;

	//! Called when the catalog is detached
	DUCKDB_API virtual void OnDetach(ClientContext &context);

protected:
	//! Resolve a bound schema path, preserving time travel and error context at every level.
	DUCKDB_API optional_ptr<SchemaCatalogEntry>
	LookupSchemaPath(CatalogTransaction transaction, const EntryLookupInfo &schema_lookup, OnEntryNotFound if_not_found,
	                 const std::function<optional_ptr<CatalogEntry>(const EntryLookupInfo &)> &lookup_root,
	                 const std::function<bool(CatalogEntry &)> &visible = nullptr);

	//! Reference to the database
	AttachedDatabase &db;

	//! (optionally) a default table to query for `SELECT * FROM <catalog_name>;`
	Identifier default_table;
	Identifier default_table_schema;

public:
	//! Lookup an entry using TryLookupEntry, throws if entry not found and if_not_found == THROW_EXCEPTION
	CatalogEntryLookup LookupEntry(CatalogEntryRetriever &retriever, const EntryLookupInfo &lookup_info,
	                               OnEntryNotFound if_not_found);

private:
	//! Look up an entry within this catalog and handle autoloading and errors
	optional_ptr<CatalogEntry> GetEntryInCatalog(CatalogEntryRetriever &retriever, const EntryLookupInfo &lookup_info,
	                                             OnEntryNotFound if_not_found);
	//! Lookup an entry in the schema (taken from the lookup_info), returning the entry and schema if they exist
	virtual CatalogEntryLookup TryLookupEntryInternal(CatalogTransaction transaction,
	                                                  const EntryLookupInfo &lookup_info);
	//! Looks the entry up within this catalog only, using the schema carried in the lookup_info. Does not resolve the
	//! catalog by name, so it is safe during WAL replay where the catalog may not yet be registered by name.
	CatalogEntryLookup TryLookupEntry(CatalogEntryRetriever &retriever, const EntryLookupInfo &lookup_info,
	                                  OnEntryNotFound if_not_found);
	//! Resolves the catalog/schema qualification carried in the lookup_info against the search path and looks the
	//! entry up. Sets CatalogEntryLookup->error depending on if_not_found when no entry is found
	static CatalogEntryLookup TryLookupEntryAcrossCatalogs(CatalogEntryRetriever &retriever,
	                                                       const EntryLookupInfo &lookup_info,
	                                                       OnEntryNotFound if_not_found);
	static CatalogEntryLookup TryLookupEntry(CatalogEntryRetriever &retriever, const vector<CatalogLookup> &lookups,
	                                         const EntryLookupInfo &lookup_info, OnEntryNotFound if_not_found,
	                                         bool allow_default_lookup);

	//! Looks for a Catalog with a DefaultTable that matches the lookup
	static CatalogEntryLookup TryLookupDefaultTable(CatalogEntryRetriever &retriever,
	                                                const EntryLookupInfo &lookup_info,
	                                                bool allow_ignore_at_clause = false);

	//! Looks for a non-table entry in the default schema of any implicit search catalog
	static CatalogEntryLookup TryLookupDefaultSchema(CatalogEntryRetriever &retriever,
	                                                 const EntryLookupInfo &lookup_info);

	//! Return an exception with did-you-mean suggestion.
	static CatalogException CreateMissingEntryException(CatalogEntryRetriever &retriever,
	                                                    const EntryLookupInfo &lookup_info,
	                                                    const reference_set_t<SchemaCatalogEntry> &schemas);

	//! Return the close entry name, the distance and the belonging schema.
	static vector<SimilarCatalogEntry> SimilarEntriesInSchemas(ClientContext &context,
	                                                           const EntryLookupInfo &lookup_info,
	                                                           const reference_set_t<SchemaCatalogEntry> &schemas);

	virtual void DropSchema(ClientContext &context, DropInfo &info) = 0;
	DUCKDB_API virtual void AlterSchemaEntry(CatalogTransaction transaction, SchemaCatalogEntry &schema,
	                                         AlterInfo &info);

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

} // namespace duckdb
