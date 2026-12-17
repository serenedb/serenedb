#include "iresearch/catalog/catalog.hpp"

#include "iresearch/catalog/catalog_search_path.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/catalog/catalog_entry/database_entry.hpp"
#include "iresearch/catalog/catalog_entry/list.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/default/default_schemas.hpp"
#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"
#include "iresearch/common/enums/catalog_type.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/parsed_data/alter_scalar_function_info.hpp"
#include "iresearch/parser/parsed_data/alter_schema_info.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/create_aggregate_function_info.hpp"
#include "iresearch/parser/parsed_data/create_collation_info.hpp"
#include "iresearch/parser/parsed_data/create_coordinate_system_info.hpp"
#include "iresearch/parser/parsed_data/create_copy_function_info.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/parser/parsed_data/create_job_info.hpp"
#include "iresearch/parser/parsed_data/create_pragma_function_info.hpp"
#include "iresearch/parser/parsed_data/create_tokenizer_info.hpp"
#include "iresearch/parser/parsed_data/create_secret_info.hpp"
#include "iresearch/parser/sql_statement.hpp"
#include "iresearch/parser/parsed_data/create_scalar_function_info.hpp"
#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/parser/parsed_data/create_sequence_info.hpp"
#include "iresearch/parser/parsed_data/create_table_function_info.hpp"
#include "iresearch/parser/parsed_data/create_type_info.hpp"
#include "iresearch/parser/parsed_data/create_view_info.hpp"
#include "iresearch/parser/parsed_data/drop_info.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/planner/parsed_data/bound_create_table_info.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder/index_binder.hpp"
#include "iresearch/catalog/default/default_types.hpp"
#include "iresearch/main/connection.hpp"
#include "iresearch/common/fault_points.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/transaction/meta_transaction.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/catalog/similar_catalog_entry.hpp"
#include "iresearch/storage/database_size.hpp"
#include "iresearch/storage/storage_extension.hpp"
#include "iresearch/storage/storage_info.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/logging/logger.hpp"
#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

Catalog::Catalog(AttachedDatabase &db) : db(db) {
}

Catalog::~Catalog() {
}

DatabaseInstance &Catalog::GetDatabase() {
	return db.GetDatabase();
}

AttachedDatabase &Catalog::GetAttached() {
	return db;
}

const AttachedDatabase &Catalog::GetAttached() const {
	return db;
}

const Identifier &Catalog::GetName() const {
	return GetAttached().GetName();
}

idx_t Catalog::GetOid() {
	return GetAttached().oid;
}

Catalog &Catalog::GetSystemCatalog(ClientContext &context) {
	return Catalog::GetSystemCatalog(*context.db);
}

optional_ptr<Catalog> Catalog::GetCatalogEntry(CatalogEntryRetriever &retriever, const Identifier &catalog_name) {
	auto &context = retriever.GetContext();
	auto &db_manager = DatabaseManager::Get(context);
	if (catalog_name == TEMP_CATALOG) {
		return &ClientData::Get(context).temporary_objects->GetCatalog();
	}
	auto entry =
	    db_manager.GetDatabase(context, IsInvalidCatalog(catalog_name) ? retriever.DefaultCatalog() : catalog_name);
	if (!entry) {
		return nullptr;
	}
	return &entry->GetCatalog();
}

static optional_ptr<Catalog> VisibleCatalog(CatalogEntryRetriever &retriever, const Identifier &catalog_name) {
	auto catalog = Catalog::GetCatalogEntry(retriever, catalog_name);
	if (catalog && !retriever.Shows(catalog->GetAttached())) {
		return nullptr;
	}
	return catalog;
}

optional_ptr<Catalog> Catalog::GetCatalogEntry(ClientContext &context, const Identifier &catalog_name) {
	CatalogEntryRetriever entry_retriever(context);
	return GetCatalogEntry(entry_retriever, catalog_name);
}

SqlCompatibility Catalog::DefaultCompatibility(ClientContext &context) {
	auto database = DatabaseManager::Get(context).GetDatabase(context, DatabaseManager::TryGetDefaultDatabase(context));
	return database ? database->GetCatalog().Compatibility() : SqlCompatibility::DUCK;
}

Catalog &Catalog::GetCatalog(CatalogEntryRetriever &retriever, const Identifier &catalog_name) {
	auto catalog = Catalog::GetCatalogEntry(retriever, catalog_name);
	if (!catalog) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
		                ERR_MSG("Catalog ", SQLQuotedIdentifier::ToString(catalog_name), " does not exist!"));
	}
	return *catalog;
}

Catalog &Catalog::GetCatalog(ClientContext &context, const Identifier &catalog_name) {
	CatalogEntryRetriever entry_retriever(context);
	return GetCatalog(entry_retriever, catalog_name);
}

Catalog &Catalog::GetDDLCatalog(ClientContext &context, CatalogType type, const Identifier &catalog_name) {
	auto &system = GetSystemCatalog(context);
	if (ObjectKindOf(type).container == ObjectContainer::CLUSTER || catalog_name == system.GetName()) {
		return system;
	}
	return GetCatalog(context, catalog_name);
}

//===--------------------------------------------------------------------===//
// Schema
//===--------------------------------------------------------------------===//
optional_ptr<CatalogEntry> Catalog::CreateSchema(ClientContext &context, CreateSchemaInfo &info) {
	auto supports_create_schema = SupportsCreateSchema(info);
	if (supports_create_schema.HasError()) {
		supports_create_schema.Throw();
	}
	return CreateSchema(GetCatalogTransaction(context), info);
}

void Catalog::NoticeSkippedCreate(ClientContext &context, const CreateInfo &info, optional_ptr<CatalogEntry> created,
                                  const Identifier &name) {
	if (created || info.on_conflict != OnCreateConflict::IGNORE_ON_CONFLICT) {
		return;
	}
	context.NoticeUser(CatalogTypeDuplicateCode(info.type), absl::StrCat(CatalogTypeToNoun(info.type), " \"",
	                                                                     name.GetIdentifierName(),
	                                                                     "\" already exists, skipping"));
}

CatalogTransaction Catalog::GetCatalogTransaction(ClientContext &context) {
	return CatalogTransaction(*this, context);
}

SchemaCatalogEntry &Catalog::GetEntrySchema(NoCheckTag, CatalogTransaction transaction, const QualifiedName &name) {
	auto &path = name.Path();
	if (path.size() <= 3) {
		return GetSchema(transaction, name.Schema());
	}
	// nested entry ([catalog, schema_path..., name]): navigate the (nested) schema path
	std::vector<Identifier> schema_path(path.begin() + 1, path.end() - 1);
	return *GetSchema(transaction, schema_path, OnEntryNotFound::THROW_EXCEPTION);
}

//===--------------------------------------------------------------------===//
// Table
//===--------------------------------------------------------------------===//
optional_ptr<CatalogEntry> Catalog::CreateTable(ClientContext &context, BoundCreateTableInfo &info) {
	return CreateTable(GetCatalogTransaction(context), info);
}

optional_ptr<CatalogEntry> Catalog::CreateTable(ClientContext &context, std::unique_ptr<CreateTableInfo> info) {
	auto binder = Binder::CreateBinder(context);
	auto bound_info = binder->BindCreateTableInfo(std::move(info));
	return CreateTable(context, *bound_info);
}

optional_ptr<CatalogEntry> Catalog::CreateTable(CatalogTransaction transaction, SchemaCatalogEntry &schema,
                                                BoundCreateTableInfo &info) {
	auto supports_create_table = SupportsCreateTable(info);
	if (supports_create_table.HasError()) {
		supports_create_table.Throw();
	}
	return schema.CreateTable(transaction, info);
}

optional_ptr<CatalogEntry> Catalog::CreateTable(CatalogTransaction transaction, BoundCreateTableInfo &info) {
	auto &schema = GetEntrySchema(transaction, info.base->GetQualifiedName());
	return CreateTable(transaction, schema, info);
}

//===--------------------------------------------------------------------===//
// View
//===--------------------------------------------------------------------===//
optional_ptr<CatalogEntry> Catalog::CreateView(CatalogTransaction transaction, CreateViewInfo &info) {
	auto &schema = GetEntrySchema(transaction, info.GetQualifiedName());
	return CreateView(transaction, schema, info);
}

optional_ptr<CatalogEntry> Catalog::CreateView(ClientContext &context, CreateViewInfo &info) {
	return CreateView(GetCatalogTransaction(context), info);
}

optional_ptr<CatalogEntry> Catalog::CreateView(CatalogTransaction transaction, SchemaCatalogEntry &schema,
                                               CreateViewInfo &info) {
	return schema.CreateView(transaction, info);
}

//===--------------------------------------------------------------------===//
// Sequence
//===--------------------------------------------------------------------===//
optional_ptr<CatalogEntry> Catalog::CreateSequence(CatalogTransaction transaction, CreateSequenceInfo &info) {
	auto &schema = GetEntrySchema(transaction, info.GetQualifiedName());
	return CreateSequence(transaction, schema, info);
}

optional_ptr<CatalogEntry> Catalog::CreateSequence(ClientContext &context, CreateSequenceInfo &info) {
	return CreateSequence(GetCatalogTransaction(context), info);
}

optional_ptr<CatalogEntry> Catalog::CreateSequence(CatalogTransaction transaction, SchemaCatalogEntry &schema,
                                                   CreateSequenceInfo &info) {
	return schema.CreateSequence(transaction, info);
}

optional_ptr<CatalogEntry> Catalog::CreateJob(ClientContext &context, CreateJobInfo &info) {
	auto transaction = GetCatalogTransaction(context);
	auto &schema = GetEntrySchema(transaction, info.GetQualifiedName());
	return schema.CreateJob(transaction, info);
}

optional_ptr<CatalogEntry> Catalog::CreateTokenizer(ClientContext &context, CreateTokenizerInfo &info) {
	auto transaction = GetCatalogTransaction(context);
	auto &schema = GetEntrySchema(transaction, info.GetQualifiedName());
	return schema.CreateTokenizer(transaction, info);
}

//===--------------------------------------------------------------------===//
// Type
//===--------------------------------------------------------------------===//
optional_ptr<CatalogEntry> Catalog::CreateType(CatalogTransaction transaction, CreateTypeInfo &info) {
	auto &schema = GetEntrySchema(transaction, info.GetQualifiedName());
	return CreateType(transaction, schema, info);
}

optional_ptr<CatalogEntry> Catalog::CreateType(ClientContext &context, CreateTypeInfo &info) {
	return CreateType(GetCatalogTransaction(context), info);
}

optional_ptr<CatalogEntry> Catalog::CreateType(CatalogTransaction transaction, SchemaCatalogEntry &schema,
                                               CreateTypeInfo &info) {
	return schema.CreateType(transaction, info);
}

//===--------------------------------------------------------------------===//
// Table Function
//===--------------------------------------------------------------------===//
optional_ptr<CatalogEntry> Catalog::CreateTableFunction(CatalogTransaction transaction, CreateTableFunctionInfo &info) {
	auto &schema = GetEntrySchema(transaction, info.GetQualifiedName());
	return CreateTableFunction(transaction, schema, info);
}

optional_ptr<CatalogEntry> Catalog::CreateTableFunction(CatalogTransaction transaction, SchemaCatalogEntry &schema,
                                                        CreateTableFunctionInfo &info) {
	return schema.CreateTableFunction(transaction, info);
}

//===--------------------------------------------------------------------===//
// Copy Function
//===--------------------------------------------------------------------===//
optional_ptr<CatalogEntry> Catalog::CreateCopyFunction(CatalogTransaction transaction, CreateCopyFunctionInfo &info) {
	auto &schema = GetEntrySchema(transaction, info.GetQualifiedName());
	return CreateCopyFunction(transaction, schema, info);
}

optional_ptr<CatalogEntry> Catalog::CreateCopyFunction(CatalogTransaction transaction, SchemaCatalogEntry &schema,
                                                       CreateCopyFunctionInfo &info) {
	return schema.CreateCopyFunction(transaction, info);
}

//===--------------------------------------------------------------------===//
// Pragma Function
//===--------------------------------------------------------------------===//
optional_ptr<CatalogEntry> Catalog::CreatePragmaFunction(CatalogTransaction transaction,
                                                         CreatePragmaFunctionInfo &info) {
	auto &schema = GetEntrySchema(transaction, info.GetQualifiedName());
	return CreatePragmaFunction(transaction, schema, info);
}

optional_ptr<CatalogEntry> Catalog::CreatePragmaFunction(CatalogTransaction transaction, SchemaCatalogEntry &schema,
                                                         CreatePragmaFunctionInfo &info) {
	return schema.CreatePragmaFunction(transaction, info);
}

//===--------------------------------------------------------------------===//
// Function
//===--------------------------------------------------------------------===//
optional_ptr<CatalogEntry> Catalog::CreateFunction(CatalogTransaction transaction, CreateFunctionInfo &info) {
	auto &schema = GetEntrySchema(transaction, info.GetQualifiedName());
	return CreateFunction(transaction, schema, info);
}

optional_ptr<CatalogEntry> Catalog::CreateFunction(ClientContext &context, CreateFunctionInfo &info) {
	return CreateFunction(GetCatalogTransaction(context), info);
}

optional_ptr<CatalogEntry> Catalog::CreateFunction(CatalogTransaction transaction, SchemaCatalogEntry &schema,
                                                   CreateFunctionInfo &info) {
	return schema.CreateFunction(transaction, info);
}

//===--------------------------------------------------------------------===//
// Collation
//===--------------------------------------------------------------------===//
optional_ptr<CatalogEntry> Catalog::CreateCollation(CatalogTransaction transaction, CreateCollationInfo &info) {
	auto &schema = GetEntrySchema(transaction, info.GetQualifiedName());
	return CreateCollation(transaction, schema, info);
}

optional_ptr<CatalogEntry> Catalog::CreateCollation(CatalogTransaction transaction, SchemaCatalogEntry &schema,
                                                    CreateCollationInfo &info) {
	return schema.CreateCollation(transaction, info);
}

//===--------------------------------------------------------------------===//
// Coordinate System
//===--------------------------------------------------------------------===//

//===--------------------------------------------------------------------===//
// Index
//===--------------------------------------------------------------------===//

std::unique_ptr<LogicalOperator> Catalog::BindCreateIndex(Binder &binder, CreateStatement &stmt, TableCatalogEntry &table,
                                                     std::unique_ptr<LogicalOperator> plan) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("BindCreateIndex not supported by this catalog"));
}

std::unique_ptr<LogicalOperator> Catalog::BindCreateViewIndex(Binder &binder, CreateStatement &stmt, ViewCatalogEntry &view,
                                                         std::unique_ptr<LogicalOperator> plan) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE), ERR_MSG("can only create an index on a base table"));
}

std::unique_ptr<LogicalOperator> Catalog::BindAlterAddIndex(Binder &binder, TableCatalogEntry &table_entry,
                                                       std::unique_ptr<LogicalOperator> plan,
                                                       std::unique_ptr<CreateIndexInfo> create_info,
                                                       std::unique_ptr<AlterTableInfo> alter_info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("BindAlterAddIndex not supported by this catalog"));
}

std::unique_ptr<TableRef> Catalog::RemoteExecute(ClientContext &context, std::unique_ptr<QueryNode> node) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("RemoteExecute(QueryNode) not supported by this catalog"));
}

std::unique_ptr<TableRef> Catalog::RemoteExecute(ClientContext &context, std::unique_ptr<SQLStatement> statement) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("RemoteExecute(SQLStatement) not supported by this catalog"));
}

std::unique_ptr<TableRef> Catalog::RemoteExecute(ClientContext &context, const std::string &sql) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("RemoteExecute(string) not supported by this catalog"));
}

optional_ptr<CatalogEntry> Catalog::CreateRole(CatalogTransaction transaction, CreateRoleInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("CREATE ROLE is not supported by a ", GetCatalogType(), " catalog"));
}

optional_ptr<CatalogEntry> Catalog::CreateDatabase(CatalogTransaction transaction, CreateDatabaseInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("CREATE DATABASE is not supported by a ", GetCatalogType(), " catalog"));
}

optional_ptr<CatalogEntry> Catalog::CreateForeignServer(CatalogTransaction transaction, CreateForeignServerInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("CREATE SERVER is not supported by a ", GetCatalogType(), " catalog"));
}

optional_ptr<CatalogEntry> Catalog::CreateTablespace(CatalogTransaction transaction, CreateTablespaceInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("CREATE TABLESPACE is not supported by a ", GetCatalogType(), " catalog"));
}

void Catalog::DropTablespace(CatalogTransaction transaction, DropInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("DROP TABLESPACE is not supported by a ", GetCatalogType(), " catalog"));
}

optional_ptr<CatalogEntry> Catalog::CreateSubscription(CatalogTransaction transaction, CreateSubscriptionInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("CREATE SUBSCRIPTION is not supported by a ", GetCatalogType(), " catalog"));
}

void Catalog::Vacuum(ClientContext &context, const VacuumOptions &options, optional_ptr<CatalogEntry> target) {
}

void Catalog::Reindex(ClientContext &context, const QualifiedName &index) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("REINDEX is not supported by a ", GetCatalogType(), " catalog"));
}

void Catalog::ExecuteJob(ClientContext &context, CatalogEntry &job) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("EXECUTE JOB is not supported by a ", GetCatalogType(), " catalog"));
}

void Catalog::DropRole(CatalogTransaction transaction, const DropInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("DROP ROLE is not supported by a ", GetCatalogType(), " catalog"));
}

void Catalog::DropDatabase(CatalogTransaction transaction, DropInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("DROP DATABASE is not supported by a ", GetCatalogType(), " catalog"));
}

void Catalog::Scan(CatalogTransaction transaction, CatalogType type,
                   const std::function<void(CatalogEntry &)> &callback) {
}

optional_ptr<CatalogEntry> Catalog::LookupOwner(CatalogTransaction transaction, idx_t oid) {
	return nullptr;
}

optional_ptr<CatalogEntry> Catalog::LookupEntry(CatalogTransaction transaction, CatalogType type,
                                                const Identifier &name) {
	return nullptr;
}

void Catalog::DropForeignServer(CatalogTransaction transaction, DropInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("DROP SERVER is not supported by a ", GetCatalogType(), " catalog"));
}

void Catalog::DropSubscription(CatalogTransaction transaction, DropInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("DROP SUBSCRIPTION is not supported by a ", GetCatalogType(), " catalog"));
}

bool Catalog::SupportsPushdown(const ParsedExpression &expression) {
	return true;
}

bool Catalog::SupportsPushdown(const TableRef &ref) {
	return true;
}

bool Catalog::SupportsPushdown(const QueryNode &node) {
	return true;
}

bool Catalog::SupportsPushdown(const SQLStatement &statement) {
	return true;
}

std::string Catalog::GetConnectDisplay() {
	return GetAttached().GetName().GetIdentifierName();
}

//===--------------------------------------------------------------------===//
// Lookup Structures
//===--------------------------------------------------------------------===//
struct CatalogLookup {
	CatalogLookup(Catalog &catalog, CatalogType catalog_type, Identifier schema_p, Identifier name_p)
	    : catalog(catalog),
	      lookup_info(catalog_type, QualifiedName(catalog.GetName(), std::move(schema_p), std::move(name_p))) {
	}
	CatalogLookup(Catalog &catalog, Identifier schema_p, const EntryLookupInfo &lookup_p)
	    : catalog(catalog),
	      lookup_info(lookup_p, QualifiedName(catalog.GetName(), std::move(schema_p), lookup_p.GetEntryIdentifier())) {
	}
	//! Look the entry up in the given catalog, keeping the lookup's qualification as-is. Used for nested schema
	//! paths, which cannot be expressed as a single (catalog, schema) pair.
	CatalogLookup(Catalog &catalog, const EntryLookupInfo &lookup_p) : catalog(catalog), lookup_info(lookup_p) {
	}

	Catalog &catalog;
	//! The lookup, with its catalog/schema qualification set to the resolved (catalog, schema) pair
	EntryLookupInfo lookup_info;
};

//===--------------------------------------------------------------------===//
// Generic
//===--------------------------------------------------------------------===//
bool Catalog::InRelationNamespace(CatalogType type) {
	return absl::c_linear_search(RELATION_KINDS, type);
}

void Catalog::DropEntry(ClientContext &context, DropInfo &info) {
	if (info.type == CatalogType::SCHEMA_ENTRY) {
		// DROP SCHEMA
		DropSchema(context, info);
		return;
	}
	if (info.type == CatalogType::DATABASE_ENTRY) {
		DropDatabase(GetCatalogTransaction(context), info);
		return;
	}
	if (info.type == CatalogType::FOREIGN_SERVER_ENTRY) {
		DropForeignServer(GetCatalogTransaction(context), info);
		return;
	}
	if (info.type == CatalogType::TABLESPACE_ENTRY) {
		DropTablespace(GetCatalogTransaction(context), info);
		return;
	}
	if (info.type == CatalogType::SUBSCRIPTION_ENTRY) {
		DropSubscription(GetCatalogTransaction(context), info);
		return;
	}

	CatalogEntryRetriever retriever(NoCheck, context);
	auto lookup = LookupEntry(retriever, EntryLookupInfo(info.type, info.GetQualifiedName()), info.if_not_found);
	if (!lookup.Found()) {
		return;
	}
	lookup.schema->DropEntry(context, info);
}

SchemaCatalogEntry &Catalog::GetSchema(NoCheckTag, CatalogTransaction transaction, const Identifier &schema) {
	EntryLookupInfo schema_lookup(CatalogType::SCHEMA_ENTRY, QualifiedName(schema));
	return GetSchema(transaction, schema_lookup);
}

optional_ptr<SchemaCatalogEntry> Catalog::GetSchema(NoCheckTag, ClientContext &context, const Identifier &schema,
                                                    OnEntryNotFound if_not_found) {
	return GetSchema(GetCatalogTransaction(context), schema, if_not_found);
}

optional_ptr<SchemaCatalogEntry> Catalog::GetSchema(NoCheckTag, CatalogTransaction transaction,
                                                    const Identifier &schema, OnEntryNotFound if_not_found) {
	EntryLookupInfo schema_lookup(CatalogType::SCHEMA_ENTRY, QualifiedName(schema));
	return LookupSchema(transaction, schema_lookup, if_not_found);
}

optional_ptr<SchemaCatalogEntry> Catalog::GetSchema(NoCheckTag, ClientContext &context,
                                                    const EntryLookupInfo &schema_lookup,
                                                    OnEntryNotFound if_not_found) {
	return LookupSchema(GetCatalogTransaction(context), schema_lookup, if_not_found);
}

optional_ptr<SchemaCatalogEntry> Catalog::GetSchema(NoCheckTag, ClientContext &context, const Identifier &catalog_name,
                                                    const Identifier &schema, OnEntryNotFound if_not_found) {
	CatalogEntryRetriever retriever(NoCheck, context);
	EntryLookupInfo schema_lookup(CatalogType::SCHEMA_ENTRY, QualifiedName(catalog_name, Identifier(), schema));
	return FindSchema(retriever, schema_lookup, if_not_found).schema;
}

struct SchemaPathCandidateList {
	std::vector<std::vector<Identifier>> candidates;
	std::string parse_error;
};

optional_ptr<SchemaCatalogEntry>
Catalog::LookupSchemaPath(CatalogTransaction transaction, const EntryLookupInfo &schema_lookup,
                          OnEntryNotFound if_not_found,
                          const std::function<optional_ptr<CatalogEntry>(const EntryLookupInfo &)> &lookup_root,
                          const std::function<bool(CatalogEntry &)> &visible) {
	auto &path = schema_lookup.GetQualifiedName().Path();
	optional_ptr<SchemaCatalogEntry> schema;
	// Bound schema lookups lead with the catalog; bare lookups contain just the schema name.
	for (idx_t i = path.size() > 1 ? 1 : 0; i < path.size(); i++) {
		if (path[i].empty()) {
			continue;
		}
		EntryLookupInfo lookup(schema_lookup, QualifiedName(path[i]));
		auto entry = schema ? schema->LookupEntry(transaction, lookup) : lookup_root(lookup);
		if (entry && schema && visible && !visible(*entry)) {
			entry = nullptr;
		}
		if (!entry) {
			if (if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
				THROW_SQL_ERROR_FROM_DATA(MissingEntryError(lookup, ""));
			}
			return nullptr;
		}
		schema = entry->Cast<SchemaCatalogEntry>();
	}
	return schema;
}

optional_ptr<SchemaCatalogEntry> Catalog::GetSchema(NoCheckTag, ClientContext &context, const Identifier &catalog_name,
                                                    const std::vector<Identifier> &schema_path,
                                                    OnEntryNotFound if_not_found) {
	CatalogEntryRetriever retriever(NoCheck, context);
	return FindSchema(retriever, catalog_name, schema_path, if_not_found).schema;
}

CatalogEntryLookup Catalog::FindSchema(CatalogEntryRetriever &retriever, const Identifier &catalog_name,
                                       const std::vector<Identifier> &schema_path, OnEntryNotFound if_not_found) {
	D_ASSERT(!schema_path.empty());
	auto found = FindSchema(
	    retriever,
	    EntryLookupInfo(CatalogType::SCHEMA_ENTRY, QualifiedName(catalog_name, Identifier(), schema_path[0])),
	    if_not_found);
	if (!found.schema || schema_path.size() == 1) {
		return found;
	}
	auto &root = *found.schema;
	auto &catalog = root.catalog;
	auto path = schema_path;
	path.insert(path.begin(), catalog.GetName());
	EntryLookupInfo lookup(CatalogType::SCHEMA_ENTRY, QualifiedName::FromPath(std::move(path)));
	auto &context = retriever.GetContext();
	found.schema = catalog.LookupSchemaPath(
	    catalog.GetCatalogTransaction(context), lookup, if_not_found,
	    [&](const EntryLookupInfo &) -> optional_ptr<CatalogEntry> { return &root; },
	    [&](CatalogEntry &entry) {
		    found.hidden = !retriever.Shows(entry);
		    return !found.hidden;
	    });
	found.entry = found.schema.get();
	return found;
}

optional_ptr<SchemaCatalogEntry> Catalog::GetSchema(NoCheckTag, CatalogTransaction transaction,
                                                    const std::vector<Identifier> &schema_path,
                                                    OnEntryNotFound if_not_found) {
	D_ASSERT(!schema_path.empty());
	auto path = schema_path;
	path.insert(path.begin(), GetName());
	EntryLookupInfo lookup(CatalogType::SCHEMA_ENTRY, QualifiedName::FromPath(std::move(path)));
	return LookupSchemaPath(transaction, lookup, if_not_found,
	                        [&](const EntryLookupInfo &root) -> optional_ptr<CatalogEntry> {
		                        return LookupSchema(transaction, root, if_not_found).get();
	                        });
}

SchemaCatalogEntry &Catalog::GetSchema(NoCheckTag, CatalogTransaction transaction,
                                       const EntryLookupInfo &schema_lookup) {
	return *LookupSchema(transaction, schema_lookup, OnEntryNotFound::THROW_EXCEPTION);
}

bool Catalog::CheckAmbiguousCatalogOrSchema(ClientContext &context, const Identifier &schema) {
	if (Supports(RemoteCapability::IS_REMOTE)) {
		// skip this check for remote catalogs
		return false;
	}
	EntryLookupInfo schema_lookup(CatalogType::SCHEMA_ENTRY, QualifiedName(schema));
	return !!GetSchema(context, schema_lookup, OnEntryNotFound::RETURN_NULL);
}

static idx_t ListingRank(Catalog &catalog) {
	return catalog.Compatibility() == SqlCompatibility::POSTGRES ? 0 : 1;
}

static void LogSkippedListing(ClientContext &context, std::string_view what, const std::exception &ex) {
	auto message = absl::StrCat("catalog listing skipped ", what, ": ", ErrorData(ex).Message());
	if (!context.EmitNotice(irs::pg::NoticeLevel::Warning,
	                        SQL_ERROR_DATA(ERR_CODE(ERRCODE_WARNING), ERR_MSG(message)))) {
		DUCKDB_LOG_DEBUG(context, message);
	}
}

//===--------------------------------------------------------------------===//
// Lookup
//===--------------------------------------------------------------------===//
std::vector<SimilarCatalogEntry> Catalog::SimilarEntriesInSchemas(ClientContext &context, const EntryLookupInfo &lookup_info,
                                                             const reference_set_t<SchemaCatalogEntry> &schemas) {
	std::vector<SimilarCatalogEntry> results;
	for (auto schema_ref : schemas) {
		auto &schema = schema_ref.get();
		if (!CatalogEntryRetriever(context).Shows(schema.catalog.GetAttached())) {
			continue;
		}
		SimilarCatalogEntry entry;
		try {
			auto transaction = schema.catalog.GetCatalogTransaction(context);
			entry = schema.GetSimilarEntry(transaction, lookup_info);
		} catch (const irs::SqlException &ex) {
			if (ex.Error().errcode == ERRCODE_QUERY_CANCELED) {
				throw;
			}
			continue;
		} catch (const std::exception &) {
			// Suggestions are best effort. Enumerating an attached remote catalog can
			// fail on its own terms (loading table metadata, starting a transaction),
			// and that must not replace the caller's "does not exist" with an
			// unrelated error from a catalog the user never named.
			continue;
		}
		if (!entry.Found()) {
			// no similar entry found
			continue;
		}
		if (results.empty() || results[0].score <= entry.score) {
			if (!results.empty() && results[0].score < entry.score) {
				results.clear();
			}

			results.push_back(entry);
			results.back().schema = &schema;
		}
	}
	return results;
}

std::vector<CatalogSearchEntry> GetCatalogEntries(CatalogEntryRetriever &retriever, const Identifier &catalog,
                                             const Identifier &schema, CatalogType lookup_type = CatalogType::INVALID) {
	auto &context = retriever.GetContext();
	std::vector<CatalogSearchEntry> entries;
	auto &search_path = retriever.GetSearchPath();
	if (IsInvalidCatalog(catalog) && IsInvalidSchema(schema)) {
		// no catalog or schema provided - scan the entire search path.
		if (lookup_type == CatalogType::INVALID || lookup_type == CatalogType::TABLE_ENTRY) {
			entries = search_path.Get();
		} else {
			// for non-table lookups, resolve implicit catalogs that requested precedence to their default schema in
			// place
			entries = search_path.GetWithPrecedenceSchemas(context);
		}
	} else if (IsInvalidCatalog(catalog)) {
		auto catalogs = search_path.GetCatalogsForSchema(schema);
		for (auto &catalog_name : catalogs) {
			entries.emplace_back(catalog_name, schema);
		}
		if (entries.empty()) {
			auto &default_entry = search_path.GetDefault();
			if (!IsInvalidCatalog(default_entry.GetCatalog())) {
				entries.emplace_back(default_entry.GetCatalog(), schema);
			} else if (auto default_database = retriever.DefaultCatalog(); !IsInvalidCatalog(default_database)) {
				entries.emplace_back(std::move(default_database), schema);
			}
		}
	} else if (IsInvalidSchema(schema)) {
		auto schemas = search_path.GetSchemasForCatalog(catalog);
		for (auto &schema_name : schemas) {
			entries.emplace_back(catalog, schema_name);
		}
		if (entries.empty()) {
			auto catalog_entry = Catalog::GetCatalogEntry(context, catalog);
			if (!catalog_entry) {
				entries.emplace_back(catalog, DEFAULT_SCHEMA);
			} else {
				auto default_schema = catalog_entry->GetDefaultSchema();
				// a catalog without a default schema has no implicit schema to fall back on
				if (default_schema) {
					entries.emplace_back(catalog, *default_schema);
				}
			}
		}
	} else {
		// specific catalog and schema provided
		entries.emplace_back(catalog, schema);
	}
	return entries;
}

void FindMinimalQualification(CatalogEntryRetriever &retriever, const Identifier &catalog_name,
                              const Identifier &schema_name, bool &qualify_database, bool &qualify_schema) {
	// check if we can we qualify ONLY the schema
	bool found = false;
	auto entries = GetCatalogEntries(retriever, Identifier::InvalidCatalog(), schema_name);
	for (auto &entry : entries) {
		if (entry.GetCatalog() == catalog_name && entry.GetSchema() == schema_name) {
			found = true;
			break;
		}
	}
	if (found) {
		qualify_database = false;
		qualify_schema = true;
		return;
	}
	// check if we can qualify ONLY the catalog
	found = false;
	entries = GetCatalogEntries(retriever, catalog_name, Identifier::InvalidSchema());
	for (auto &entry : entries) {
		if (entry.GetCatalog() == catalog_name && entry.GetSchema() == schema_name) {
			found = true;
			break;
		}
	}
	if (found) {
		qualify_database = true;
		qualify_schema = false;
		return;
	}
	// need to qualify both catalog and schema
	qualify_database = true;
	qualify_schema = true;
}

bool IsTableFunction(CatalogType type) {
	switch (type) {
	case CatalogType::TABLE_FUNCTION_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
	case CatalogType::PRAGMA_FUNCTION_ENTRY:
		return true;
	default:
		return false;
	}
}

bool IsScalarFunction(CatalogType type) {
	switch (type) {
	case CatalogType::SCALAR_FUNCTION_ENTRY:
	case CatalogType::AGGREGATE_FUNCTION_ENTRY:
	case CatalogType::MACRO_ENTRY:
		return true;
	default:
		return false;
	}
}

irs::pg::SqlErrorData Catalog::UnrecognizedConfigurationError(ClientContext &context, const Identifier &name) {
	if (Settings::IsValidCustomName(name.GetIdentifierName())) {
		return SQL_ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
		                      ERR_MSG("unrecognized configuration parameter ", SQLQuotedIdentifier::ToString(name)));
	}
	// get a list of all options
	const auto visible = [&](const Identifier &setting) {
		return Settings::IsVisible(context, Role(context), setting);
	};
	std::vector<Identifier> potential_names;
	for (auto &option : DBConfig::GetOptionNames()) {
		if (visible(option)) {
			potential_names.push_back(option);
		}
	}
	const bool has_suggestions = !potential_names.empty();
	return SQL_ERROR_DATA(
	    ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
	    ERR_MSG("unrecognized configuration parameter ", SQLQuotedIdentifier::ToString(name), has_suggestions ? "\n" : "",
	            has_suggestions ? StringUtil::CandidatesErrorMessage(IdentifiersToStrings(potential_names),
	                                                                 name.GetIdentifierName(), "Did you mean")
	                            : std::string()));
}

irs::pg::SqlErrorData Catalog::CreateMissingEntryError(CatalogEntryRetriever &retriever,
                                                       const EntryLookupInfo &lookup_info,
                                                       const reference_set_t<SchemaCatalogEntry> &schemas) {
	auto &context = retriever.GetContext();
	auto entries = SimilarEntriesInSchemas(context, lookup_info, schemas);
	auto max_schema_count = Settings::Get<CatalogErrorMaxSchemasSetting>(context);

	reference_set_t<SchemaCatalogEntry> unseen_schemas;
	auto &db_manager = DatabaseManager::Get(context);
	auto databases = db_manager.GetDatabases(context);
	absl::c_stable_sort(databases,
	                    [](const std::shared_ptr<AttachedDatabase> &left, const std::shared_ptr<AttachedDatabase> &right) {
		                    return ListingRank(left->GetCatalog()) < ListingRank(right->GetCatalog());
	                    });

	auto default_database = retriever.DefaultCatalog();
	identifier_set_t search_path_catalogs;
	for (auto &entry : retriever.GetSearchPath().Get()) {
		search_path_catalogs.insert(IsInvalidCatalog(entry.GetCatalog()) ? default_database : entry.GetCatalog());
	}
	for (const auto &database : databases) {
		if (unseen_schemas.size() >= max_schema_count) {
			break;
		}
		if (database->GetVisibility() == AttachVisibility::HIDDEN || !search_path_catalogs.count(database->GetName()) ||
		    !CatalogEntryRetriever(context).Shows(*database)) {
			continue;
		}
		std::vector<std::reference_wrapper<SchemaCatalogEntry>> current_schemas;
		try {
			current_schemas = database->GetCatalog().GetSchemas(context);
		} catch (const irs::SqlException &ex) {
			if (ex.Error().errcode == ERRCODE_QUERY_CANCELED) {
				throw;
			}
			continue;
		} catch (const std::exception &) {
			continue;
		}
		for (auto &current_schema : current_schemas) {
			if (unseen_schemas.size() >= max_schema_count) {
				break;
			}
			unseen_schemas.insert(current_schema.get());
		}
	}

	// entries in other schemas get a penalty
	// however, if there is an exact match in another schema, we will always show it
	static constexpr const double UNSEEN_PENALTY = 0.2;
	auto unseen_entries = SimilarEntriesInSchemas(context, lookup_info, unseen_schemas);
	std::set<std::string> suggestions;

	if (!unseen_entries.empty() && (unseen_entries[0].score == 1.0 || unseen_entries[0].score - UNSEEN_PENALTY >
	                                                                      (entries.empty() ? 0.0 : entries[0].score))) {
		// the closest matching entry requires qualification as it is not in the default search path
		// check how to minimally qualify this entry
		for (auto &unseen_entry : unseen_entries) {
			auto &catalog_name = unseen_entry.schema->catalog.GetName();
			auto &schema_name = unseen_entry.schema->name;
			bool qualify_database = true;
			bool qualify_schema = true;
			try {
				FindMinimalQualification(retriever, catalog_name, schema_name, qualify_database, qualify_schema);
			} catch (const irs::SqlException &ex) {
				if (ex.Error().errcode == ERRCODE_QUERY_CANCELED) {
					throw;
				}
				qualify_database = true;
				qualify_schema = true;
			} catch (const std::exception &) {
				qualify_database = true;
				qualify_schema = true;
			}
			suggestions.insert(unseen_entry.GetQualifiedName(qualify_database, qualify_schema));
		}
	} else if (!entries.empty()) {
		for (auto &entry : entries) {
			suggestions.insert(entry.name.GetIdentifierName());
		}
	}

	std::string did_you_mean;
	if (suggestions.size() > 2) {
		auto last = std::prev(suggestions.end());
		did_you_mean = absl::StrJoin(suggestions.begin(), last, ", ");
		absl::StrAppend(&did_you_mean, ", or ", *last);
	} else {
		did_you_mean = absl::StrJoin(suggestions, " or ");
	}

	return MissingEntryError(lookup_info, did_you_mean);
}

enum class SchemaAccess : uint8_t { USABLE, HIDDEN, NO_USAGE };

static SchemaAccess RestrictToRole(CatalogEntryRetriever &retriever, CatalogEntryLookup &result) {
	if (!result.schema) {
		if (result.Found() && !retriever.Shows(*result.entry)) {
			result.entry = nullptr;
			result.hidden = true;
		}
		return SchemaAccess::USABLE;
	}
	const auto view = retriever.View(*result.schema);
	if (!view.shown) {
		result = {nullptr, nullptr, ErrorData(), result.Found()};
		return SchemaAccess::HIDDEN;
	}
	if (!Check<AclMode::Usage>(retriever.GetContext(), retriever.LookupRole(), *result.schema)) {
		result.hidden = result.Found();
		return SchemaAccess::NO_USAGE;
	}
	if (result.Found() && !retriever.Shows(*result.entry, view)) {
		result.entry = nullptr;
		result.hidden = true;
	}
	return SchemaAccess::USABLE;
}

CatalogEntryLookup Catalog::TryLookupEntryInternal(CatalogTransaction transaction, const EntryLookupInfo &lookup_info) {
	if (lookup_info.GetAtClause() && !SupportsTimeTravel()) {
		return {nullptr, nullptr,
		        ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Catalog type does not support time travel"))};
	}
	// the (possibly nested) schema qualification is everything up to the entry name; LookupSchema resolves it
	auto &full_path = lookup_info.GetQualifiedName().Path();
	std::vector<Identifier> schema_path(full_path.begin(), full_path.end() - 1);
	auto schema_lookup = EntryLookupInfo::SchemaLookup(lookup_info, std::move(schema_path));
	auto schema_entry = LookupSchema(transaction, schema_lookup, OnEntryNotFound::RETURN_NULL);
	if (!schema_entry) {
		return {nullptr, nullptr, ErrorData()};
	}
	auto entry = schema_entry->LookupEntry(transaction, lookup_info);
	if (!entry) {
		return {schema_entry, nullptr, ErrorData()};
	}
	return {schema_entry, entry, ErrorData()};
}

CatalogEntryLookup Catalog::TryLookupEntry(CatalogEntryRetriever &retriever, const EntryLookupInfo &lookup_info,
                                           OnEntryNotFound if_not_found) {
	// Looks the entry up within this catalog only (the lookup_info's catalog qualification is ignored). This does not
	// resolve the catalog by name, so it is safe to use in contexts where the catalog is not yet registered (e.g. WAL
	// replay).
	auto &context = retriever.GetContext();
	auto &role = retriever.LookupRole();
	auto &schema = lookup_info.GetSchema();
	reference_set_t<SchemaCatalogEntry> schemas;
	bool hidden = false;
	if (IsInvalidSchema(schema)) {
		// try all schemas for this catalog
		auto entries = GetCatalogEntries(retriever, GetName(), Identifier::InvalidSchema());
		for (auto &entry : entries) {
			auto &candidate_schema = entry.GetSchema();
			auto transaction = GetCatalogTransaction(context);
			auto result = TryLookupEntryInternal(
			    transaction, EntryLookupInfo(lookup_info, QualifiedName(GetName(), candidate_schema,
			                                                            lookup_info.GetEntryIdentifier())));
			const auto access = RestrictToRole(retriever, result);
			hidden |= result.hidden;
			if (access != SchemaAccess::USABLE) {
				continue;
			}
			if (result.Found()) {
				return result;
			}
			if (result.schema) {
				schemas.insert(*result.schema);
			}
		}
	} else {
		auto transaction = GetCatalogTransaction(context);
		auto result = TryLookupEntryInternal(transaction, lookup_info);
		if (RestrictToRole(retriever, result) == SchemaAccess::NO_USAGE) {
			Check<AclMode::Usage>(context, role, *result.schema).Require();
		}
		if (result.Found()) {
			return result;
		}
		hidden = result.hidden;
		if (result.schema) {
			schemas.insert(*result.schema);
		}
	}

	if (if_not_found == OnEntryNotFound::RETURN_NULL) {
		return {nullptr, nullptr, ErrorData(), hidden};
	}
	if (!GetCatalogEntry(context, retriever.DefaultCatalog())) {
		return {nullptr, nullptr, ErrorData(MissingEntryError(lookup_info, ""))};
	}
	return {nullptr, nullptr, ErrorData(CreateMissingEntryError(retriever, lookup_info, schemas))};
}

CatalogEntryLookup Catalog::TryLookupEntryAcrossCatalogs(CatalogEntryRetriever &retriever,
                                                         const EntryLookupInfo &lookup_info,
                                                         OnEntryNotFound if_not_found) {
	auto &catalog = lookup_info.GetCatalog();
	auto &schema = lookup_info.GetSchema();
	std::vector<CatalogLookup> lookups;
	auto &lookup_path = lookup_info.GetQualifiedName().Path();
	if (lookup_path.size() > 3) {
		// the entry is qualified with a nested schema path ([catalog, schema path..., name]) - this is unambiguous,
		// so we look it up directly in the given catalog instead of expanding the search path
		auto catalog_entry = VisibleCatalog(retriever, lookup_path.front());
		if (!catalog_entry) {
			if (if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
				                ERR_MSG("Catalog ", SQLQuotedIdentifier::ToString(lookup_path.front()), " does not exist!"));
			}
			return {nullptr, nullptr, ErrorData()};
		}
		lookups.emplace_back(*catalog_entry, lookup_info);
		return TryLookupEntry(retriever, lookups, lookup_info, if_not_found, false);
	}
	auto type = lookup_info.GetCatalogType();
	auto entries = GetCatalogEntries(retriever, catalog, schema, type);
	const bool routine = IsScalarFunction(type) || IsTableFunction(type);
	const bool skip_temporary = routine && catalog.empty() && schema.empty() && retriever.SkipsTemporaryRoutines();
	std::vector<CatalogLookup> final_lookups;
	lookups.reserve(entries.size());
	for (auto &entry : entries) {
		if (skip_temporary && entry.GetCatalog() == TEMP_CATALOG) {
			continue;
		}
		auto catalog_entry = VisibleCatalog(retriever, entry.GetCatalog());
		if (!catalog_entry) {
			if (IsInvalidCatalog(entry.GetCatalog())) {
				// the search path's default-database entry, with no database attached: nothing to search there
				continue;
			}
			if (if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
				                ERR_MSG("Catalog ", SQLQuotedIdentifier::ToString(entry.GetCatalog()), " does not exist!"));
			}
			return {nullptr, nullptr, ErrorData()};
		}
		auto lookup_behavior = catalog_entry->CatalogTypeLookupRule(lookup_info.GetCatalogType());
		if (lookup_behavior == CatalogLookupBehavior::STANDARD) {
			lookups.emplace_back(*catalog_entry, entry.GetSchema(), lookup_info);
		} else if (lookup_behavior == CatalogLookupBehavior::LOWER_PRIORITY) {
			final_lookups.emplace_back(*catalog_entry, entry.GetSchema(), lookup_info);
		}
	}

	for (auto &lookup : final_lookups) {
		lookups.emplace_back(std::move(lookup));
	}

	auto &system = GetSystemCatalog(retriever.GetContext());
	auto builtin_schema = system.GetDefaultSchema();
	if (builtin_schema && catalog.empty() && (schema.empty() || schema == *builtin_schema) &&
	    (routine || type == CatalogType::COPY_FUNCTION_ENTRY || type == CatalogType::TYPE_ENTRY ||
	     type == CatalogType::COLLATION_ENTRY)) {
		lookups.emplace_back(system, *builtin_schema, lookup_info);
	}

	bool allow_default_lookup = catalog.empty() && schema.empty();

	return TryLookupEntry(retriever, lookups, lookup_info, if_not_found, allow_default_lookup);
}

CatalogEntryLookup Catalog::LookupEntry(CatalogEntryRetriever &retriever, const EntryLookupInfo &lookup_info,
                                        OnEntryNotFound if_not_found) {
	auto res = TryLookupEntry(retriever, lookup_info, if_not_found);

	if (res.error.HasError()) {
		res.error.Throw();
	}

	return res;
}

static void ThrowDefaultTableAmbiguityException(CatalogEntryLookup &base_lookup, CatalogEntryLookup &default_table,
                                                const std::string &name) {
	auto entry_type = CatalogTypeToString(base_lookup.entry->type);
	std::string fully_qualified_name_hint;
	if (base_lookup.schema) {
		fully_qualified_name_hint = absl::StrCat(": '", SQLIdentifier::ToString(base_lookup.schema->catalog.GetName()),
		                                         ".", SQLIdentifier::ToString(base_lookup.schema->name), ".",
		                                         SQLIdentifier::ToString(base_lookup.entry->name), "'");
	}
	auto fully_qualified_catalog_name_hint =
	    absl::StrCat(": '", SQLIdentifier::ToString(default_table.schema->catalog.GetName()), ".",
	                 SQLIdentifier::ToString(default_table.schema->name), ".",
	                 SQLIdentifier::ToString(default_table.entry->name), "'");
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_AMBIGUOUS_ALIAS),
	                ERR_MSG("Ambiguity detected for '", name, "': this could either refer to the '", entry_type, "' '",
	                        name, "', or the attached catalog '", name,
	                        "' which has a default table. To avoid this error, either detach the catalog and reattach "
	                        "under a different name, or use a fully qualified name for the '",
	                        entry_type, "'", fully_qualified_name_hint, " or for the Catalog Default Table",
	                        fully_qualified_catalog_name_hint, "."));
}

static bool TakesPositionalArguments(const FunctionSignature &signature, idx_t count) {
	return signature.GetRequiredParameterCount() <= count &&
	       (signature.GetArgs() || count <= signature.GetPositionalParameterCount());
}

template <class T>
static bool AnyTakesPositionalArguments(const std::vector<std::shared_ptr<const T>> &functions, idx_t count) {
	return absl::c_any_of(functions, [&](const std::shared_ptr<const T> &function) {
		return TakesPositionalArguments(function->GetSignature(), count);
	});
}

static bool TakesPositionalArguments(CatalogEntry &entry, idx_t count) {
	if (count == DConstants::INVALID_INDEX) {
		return true;
	}
	switch (entry.type) {
	case CatalogType::SCALAR_FUNCTION_ENTRY:
		return AnyTakesPositionalArguments(entry.Cast<ScalarFunctionCatalogEntry>().functions.functions, count);
	case CatalogType::AGGREGATE_FUNCTION_ENTRY:
		return AnyTakesPositionalArguments(entry.Cast<AggregateFunctionCatalogEntry>().functions.functions, count);
	case CatalogType::TABLE_FUNCTION_ENTRY:
		return AnyTakesPositionalArguments(entry.Cast<TableFunctionCatalogEntry>().functions.functions, count);
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY: {
		auto &macros = entry.Cast<MacroCatalogEntry>().macros;
		return absl::c_any_of(macros, [&](const std::unique_ptr<MacroFunction> &macro) {
			return count <= macro->parameters.size() &&
			       count + macro->default_parameters.size() >= macro->parameters.size();
		});
	}
	default:
		return true;
	}
}

CatalogEntryLookup Catalog::TryLookupEntry(CatalogEntryRetriever &retriever, const std::vector<CatalogLookup> &lookups,
                                           const EntryLookupInfo &lookup_info, OnEntryNotFound if_not_found,
                                           bool allow_default_lookup) {
	auto &context = retriever.GetContext();
	auto &role = retriever.LookupRole();
	reference_set_t<SchemaCatalogEntry> schemas;
	bool all_errors = true;
	bool hidden = false;
	ErrorData error_data;
	CatalogEntryLookup result;
	CatalogEntryLookup other_arguments;
	CatalogEntryLookup builtin;
	const auto type = lookup_info.GetCatalogType();
	const bool shadowing = (IsScalarFunction(type) || IsTableFunction(type)) &&
	                       IsInvalidCatalog(lookup_info.GetCatalog()) && IsInvalidSchema(lookup_info.GetSchema()) &&
	                       !role.IsSystem() && retriever.GetSearchPath().PostgresMode();
	for (auto &lookup : lookups) {
		auto transaction = lookup.catalog.GetCatalogTransaction(context);
		result = lookup.catalog.TryLookupEntryInternal(transaction, lookup.lookup_info);
		const auto access = RestrictToRole(retriever, result);
		hidden |= result.hidden;
		if (access == SchemaAccess::NO_USAGE && !IsInvalidSchema(lookup_info.GetSchema())) {
			Check<AclMode::Usage>(context, role, *result.schema).Require();
		}
		if (access != SchemaAccess::USABLE) {
			result = {nullptr, nullptr, ErrorData()};
			all_errors = false;
			continue;
		}
		if (result.Found() && !TakesPositionalArguments(*result.entry, lookup_info.GetArgumentCount())) {
			if (!other_arguments.Found()) {
				other_arguments = std::move(result);
			}
			result = {nullptr, nullptr, ErrorData()};
			all_errors = false;
			continue;
		}
		if (result.Found()) {
			if (!shadowing || builtin.Found() || !result.entry->ParentCatalog().IsSystemCatalog()) {
				break;
			}
			builtin = std::move(result);
			result = {nullptr, nullptr, ErrorData()};
			continue;
		}
		if (result.schema) {
			schemas.insert(*result.schema);
			if (lookup_info.GetCatalogType() == CatalogType::TABLE_ENTRY &&
			    lookup.catalog.Compatibility() == SqlCompatibility::POSTGRES) {
				auto index = result.schema->LookupEntry(
				    transaction,
				    EntryLookupInfo(CatalogType::INDEX_ENTRY, QualifiedName(lookup_info.GetEntryIdentifier())));
				if (index && retriever.Shows(*index)) {
					break;
				}
			}
		}
		if (!result.error.HasError()) {
			all_errors = false;
		} else {
			error_data = std::move(result.error);
		}
	}
	if (builtin.Found()) {
		if (result.Found() &&
		    (result.entry->type == CatalogType::MACRO_ENTRY || result.entry->type == CatalogType::TABLE_MACRO_ENTRY) &&
		    !result.entry->ParentCatalog().IsSystemCatalog()) {
			builtin.shadowed = result.entry;
		}
		result = std::move(builtin);
	}

	// Special case for tables: we do a second lookup searching for catalogs with default tables that also match this
	// lookup
	if (lookup_info.GetCatalogType() == CatalogType::TABLE_ENTRY && allow_default_lookup) {
		if (!result.Found()) {
			result = TryLookupDefaultTable(retriever, lookup_info, false);
			hidden |= result.hidden;
			if (result.error.HasError()) {
				error_data = std::move(result.error);
			}
		} else {
			// allow_ignore_at_clause set to true to ensure `FROM <table_name> AT <version>` is considered
			// ambiguous with a default table lookup in a catalog that does not support time travel
			auto ambiguity_lookup = TryLookupDefaultTable(retriever, lookup_info, true);
			if (ambiguity_lookup.Found()) {
				ThrowDefaultTableAmbiguityException(result, ambiguity_lookup, lookup_info.GetEntryName());
			}
		}
	}

	// Special case for non-table entries (functions, macros, types): Fall back to the default schema of any
	// catalog flagged as an implicit search catalog. Ignored if the schema already had precedence.
	if (lookup_info.GetCatalogType() != CatalogType::TABLE_ENTRY && allow_default_lookup && !result.Found()) {
		result = TryLookupDefaultSchema(retriever, lookup_info);
		hidden |= result.hidden;
		if (result.error.HasError()) {
			error_data = std::move(result.error);
		}
	}

	if (!result.Found() && other_arguments.Found()) {
		result = std::move(other_arguments);
	}
	if (result.Found()) {
		return result;
	}

	if (all_errors && error_data.HasError()) {
		error_data.Throw();
	}

	if (if_not_found == OnEntryNotFound::RETURN_NULL) {
		return {nullptr, nullptr, ErrorData(), hidden};
	}

	// If we have a specific schema name and no schemas were found, the schema doesn't exist.
	// Throw an error about the schema instead of the entry. A nested schema path is unambiguous, so we report it
	// for every entry type; for a single schema level we only do so for tables (the message would otherwise hide
	// the search-path suggestions that are useful for e.g. functions).
	auto &lookup_path =
	    lookups.empty() ? lookup_info.GetQualifiedName().Path() : lookups[0].lookup_info.GetQualifiedName().Path();
	bool report_missing_schema = lookup_info.GetCatalogType() == CatalogType::TABLE_ENTRY || lookup_path.size() > 3;
	if (schemas.empty() && !lookups.empty() && report_missing_schema) {
		// the schema qualification is everything between the catalog and the entry name - for a nested schema this
		// is more than one component
		std::string schema_name;
		for (idx_t i = lookup_path.size() > 2 ? 1 : 0; i + 1 < lookup_path.size(); i++) {
			if (!lookup_path[i].empty()) {
				absl::StrAppend(&schema_name, schema_name.empty() ? "" : ".", lookup_path[i].GetIdentifierName());
			}
		}
		if (!schema_name.empty()) {
			return {nullptr, nullptr,
			        ERROR_DATA(ERR_CODE(CatalogTypeUndefinedCode(lookup_info.GetCatalogType())),
			                   ERR_MSG(CatalogTypeToString(lookup_info.GetCatalogType()), " with name \"", schema_name,
			                           ".", lookup_info.GetEntryName(), "\" does not exist because schema \"",
			                           schema_name, "\" does not exist."),
			                   CURSOR_POS(lookup_info.GetErrorContext().query_location))};
		}
	}

	if (!GetCatalogEntry(context, retriever.DefaultCatalog())) {
		return {nullptr, nullptr, ErrorData(MissingEntryError(lookup_info, ""))};
	}
	return {nullptr, nullptr, ErrorData(CreateMissingEntryError(retriever, lookup_info, schemas))};
}

CatalogEntryLookup Catalog::TryLookupDefaultTable(CatalogEntryRetriever &retriever, const EntryLookupInfo &lookup_info,
                                                  bool allow_ignore_at_clause) {
	auto catalog_by_name = VisibleCatalog(retriever, lookup_info.GetEntryIdentifier());

	if (catalog_by_name && catalog_by_name->HasDefaultTable()) {
		auto transaction = catalog_by_name->GetCatalogTransaction(retriever.GetContext());
		QueryErrorContext context;

		auto table_schema = catalog_by_name->GetDefaultTableSchema();
		auto table_name = catalog_by_name->GetDefaultTable();

		optional_ptr<BoundAtClause> at_clause;
		if (!catalog_by_name->SupportsTimeTravel() && allow_ignore_at_clause) {
			at_clause = nullptr;
		} else {
			at_clause = lookup_info.GetAtClause();
		}

		EntryLookupInfo info(CatalogType::TABLE_ENTRY,
		                     QualifiedName(catalog_by_name->GetName(), table_schema, table_name), at_clause, context);
		auto result = catalog_by_name->TryLookupEntryInternal(transaction, info);
		if (RestrictToRole(retriever, result) != SchemaAccess::USABLE) {
			return {nullptr, nullptr, ErrorData(), result.hidden};
		}
		return result;
	}

	return {nullptr, nullptr, ErrorData()};
}

CatalogEntryLookup Catalog::TryLookupDefaultSchema(CatalogEntryRetriever &retriever,
                                                   const EntryLookupInfo &lookup_info) {
	// look for the entry in the default schema of every catalog that was flagged as an implicit search catalog
	auto &search_path = retriever.GetSearchPath();
	bool hidden = false;
	for (auto &implicit_catalog : search_path.GetImplicitSearchCatalogs()) {
		auto catalog_entry = VisibleCatalog(retriever, implicit_catalog.GetCatalog());
		if (!catalog_entry) {
			continue;
		}
		auto default_schema = catalog_entry->GetDefaultSchema();
		if (!default_schema) {
			continue;
		}
		auto transaction = catalog_entry->GetCatalogTransaction(retriever.GetContext());
		EntryLookupInfo default_schema_lookup(
		    lookup_info, QualifiedName(catalog_entry->GetName(), *default_schema, lookup_info.GetEntryIdentifier()));
		auto result = catalog_entry->TryLookupEntryInternal(transaction, default_schema_lookup);
		const auto access = RestrictToRole(retriever, result);
		hidden |= result.hidden;
		if (access != SchemaAccess::USABLE) {
			continue;
		}
		if (result.Found() || result.error.HasError()) {
			return result;
		}
	}

	return {nullptr, nullptr, ErrorData(), hidden};
}

CatalogEntryLookup Catalog::Find(CatalogEntryRetriever &retriever, const EntryLookupInfo &lookup_info,
                                 OnEntryNotFound if_not_found) {
	const auto type = lookup_info.GetCatalogType();
	if (IsCatalogLevel(type)) {
		auto &context = retriever.GetContext();
		auto catalog = ObjectKindOf(type).container == ObjectContainer::CLUSTER
		                   ? &GetSystemCatalog(context)
		                   : VisibleCatalog(retriever, lookup_info.GetCatalog());
		auto entry = catalog ? catalog->LookupEntry(catalog->GetCatalogTransaction(context), type,
		                                            lookup_info.GetEntryIdentifier())
		                     : nullptr;
		const bool hidden = entry && !retriever.Shows(*entry);
		if (hidden) {
			entry = nullptr;
		}
		if (!entry && if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
			THROW_SQL_ERROR_FROM_DATA(MissingObjectError(type, lookup_info.GetEntryIdentifier()));
		}
		return {nullptr, entry, ErrorData(), hidden};
	}
	auto result = TryLookupEntryAcrossCatalogs(retriever, lookup_info, if_not_found);

	if (result.error.HasError()) {
		result.error.Throw();
	}
	D_ASSERT(result.Found() || if_not_found == OnEntryNotFound::RETURN_NULL);
	return result;
}

optional_ptr<CatalogEntry> Catalog::GetEntry(NoCheckTag, ClientContext &context, const EntryLookupInfo &lookup_info,
                                             OnEntryNotFound if_not_found) {
	CatalogEntryRetriever retriever(NoCheck, context);
	return Find(retriever, lookup_info, if_not_found).entry;
}

CatalogEntry &Catalog::GetEntry(NoCheckTag, ClientContext &context, const EntryLookupInfo &lookup_info) {
	return *GetEntry(NoCheck, context, lookup_info, OnEntryNotFound::THROW_EXCEPTION);
}

CatalogEntry &Catalog::GetEntry(NoCheckTag, ClientContext &context, CatalogType catalog_type,
                                const QualifiedName &name) {
	return GetEntry(NoCheck, context, EntryLookupInfo(catalog_type, name));
}

optional_ptr<CatalogEntry> Catalog::GetEntry(NoCheckTag, ClientContext &context, CatalogType catalog_type,
                                             const Identifier &schema, const Identifier &name,
                                             OnEntryNotFound if_not_found, QueryErrorContext error_context) {
	CatalogEntryRetriever retriever(NoCheck, context);
	return GetEntryInCatalog(
	    retriever, EntryLookupInfo(catalog_type, QualifiedName(GetName(), schema, name), error_context), if_not_found);
}

CatalogEntry &Catalog::GetEntry(NoCheckTag, ClientContext &context, CatalogType catalog_type,
                                const Identifier &schema_name, const Identifier &name) {
	return *GetEntry(NoCheck, context, catalog_type, schema_name, name, OnEntryNotFound::THROW_EXCEPTION);
}

optional_ptr<CatalogEntry> Catalog::GetBuiltinEntry(ClientContext &context, CatalogType type, const Identifier &name,
                                                    OnEntryNotFound if_not_found, QueryErrorContext error_context) {
	auto &system = GetSystemCatalog(context);
	CatalogEntryRetriever retriever(context);
	return system.GetEntryInCatalog(
	    retriever,
	    EntryLookupInfo(type, QualifiedName(system.GetName(), *system.GetDefaultSchema(), name), error_context),
	    if_not_found);
}

optional_ptr<CatalogEntry> Catalog::GetBuiltinEntry(DatabaseInstance &db, CatalogType type, const Identifier &name) {
	auto &system = GetSystemCatalog(db);
	auto transaction = CatalogTransaction::GetSystemTransaction(db);
	return system.GetSchema(transaction, *system.GetDefaultSchema()).GetEntry(transaction, type, name);
}

optional_ptr<CatalogEntry> Catalog::GetEntryInCatalog(CatalogEntryRetriever &retriever,
                                                      const EntryLookupInfo &lookup_info,
                                                      OnEntryNotFound if_not_found) {
	auto result = TryLookupEntry(retriever, lookup_info, if_not_found);

	if (result.error.HasError()) {
		result.error.Throw();
	}

	return result.entry.get();
}

CatalogEntryLookup Catalog::FindSchema(CatalogEntryRetriever &retriever, const EntryLookupInfo &schema_lookup,
                                       OnEntryNotFound if_not_found) {
	auto &catalog_name = schema_lookup.GetCatalog();
	auto entries = GetCatalogEntries(retriever, catalog_name, schema_lookup.GetEntryIdentifier());
	bool hidden = false;
	for (idx_t i = 0; i < entries.size(); i++) {
		auto catalog = VisibleCatalog(retriever, entries[i].GetCatalog());
		if (!catalog) {
			// skip if it is not an attached database
			continue;
		}
		const auto on_not_found = i + 1 == entries.size() ? if_not_found : OnEntryNotFound::RETURN_NULL;
		auto result = catalog->GetSchema(retriever.GetContext(), schema_lookup, on_not_found);
		if (result && !retriever.Shows(*result)) {
			if (on_not_found == OnEntryNotFound::THROW_EXCEPTION) {
				THROW_SQL_ERROR_FROM_DATA(MissingEntryError(schema_lookup, ""));
			}
			hidden = true;
			continue;
		}
		if (result) {
			return {result, result.get(), ErrorData()};
		}
	}
	// Catalog has not been found.
	if (if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
		                ERR_MSG("Catalog with name ", catalog_name.GetIdentifierName(), " does not exist!"),
		                CURSOR_POS(schema_lookup.GetErrorContext().query_location));
	}
	return {nullptr, nullptr, ErrorData(), hidden};
}

std::vector<std::reference_wrapper<SchemaCatalogEntry>> Catalog::GetSchemas(ClientContext &context) {
	std::vector<std::reference_wrapper<SchemaCatalogEntry>> schemas;
	ScanSchemas(context, [&](SchemaCatalogEntry &entry) { schemas.push_back(entry); });
	return schemas;
}

std::vector<std::reference_wrapper<SchemaCatalogEntry>> Catalog::GetSchemas(CatalogEntryRetriever &retriever,
                                                          const std::string &catalog_name) {
	std::vector<std::reference_wrapper<Catalog>> catalogs;
	if (IsInvalidCatalog(catalog_name)) {
		reference_set_t<Catalog> inserted_catalogs;

		auto &search_path = retriever.GetSearchPath();
		for (auto &entry : search_path.Get()) {
			auto catalog = VisibleCatalog(retriever, entry.GetCatalog());
			if (!catalog) {
				if (IsInvalidCatalog(entry.GetCatalog())) {
					// the search path's default-database entry, with no database attached
					continue;
				}
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
				                ERR_MSG("Catalog ", SQLQuotedIdentifier::ToString(entry.GetCatalog()), " does not exist!"));
			}
			if (inserted_catalogs.find(*catalog) != inserted_catalogs.end()) {
				continue;
			}
			inserted_catalogs.insert(*catalog);
			catalogs.push_back(*catalog);
		}
	} else {
		catalogs.push_back(Catalog::GetCatalog(retriever, Identifier(catalog_name)));
	}
	std::vector<std::reference_wrapper<SchemaCatalogEntry>> result;
	for (auto catalog : catalogs) {
		auto schemas = catalog.get().GetSchemas(retriever.GetContext());
		result.insert(result.end(), schemas.begin(), schemas.end());
	}
	return result;
}

std::vector<std::reference_wrapper<SchemaCatalogEntry>> Catalog::GetSchemas(ClientContext &context, const std::string &catalog_name) {
	CatalogEntryRetriever retriever(NoCheck, context);
	return GetSchemas(retriever, catalog_name);
}

static bool HoldsAny(Catalog &catalog, std::initializer_list<CatalogType> types) {
	return types.size() == 0 || absl::c_any_of(types, [&](CatalogType type) {
		       return catalog.CatalogTypeLookupRule(type) != CatalogLookupBehavior::NEVER_LOOKUP;
	       });
}

std::vector<std::reference_wrapper<SchemaCatalogEntry>>
Catalog::GetAllSchemas(const CatalogEntryRetriever &retriever, bool include_hidden,
                       const std::function<bool(AttachedDatabase &)> &needs_database,
                       std::initializer_list<CatalogType> listed) {
	auto &context = retriever.GetContext();
	std::vector<std::reference_wrapper<SchemaCatalogEntry>> result;

	auto &meta_transaction = MetaTransaction::Get(context);
	auto &databases = meta_transaction.GetStatementDatabases(context);
	for (auto &database : databases) {
		if (!include_hidden && database->GetVisibility() == AttachVisibility::HIDDEN) {
			continue;
		}
		if (needs_database && !needs_database(*database)) {
			continue;
		}
		if (!retriever.Shows(*database)) {
			continue;
		}
		// Pin the database for the meta transaction: the returned schema (and downstream entry) references
		// outlive this scope, and a catalog whose scan path starts no transaction (e.g. snapshot-backed
		// catalogs) would otherwise be destroyed by a concurrent DETACH/DROP DATABASE mid-statement.
		std::vector<std::reference_wrapper<SchemaCatalogEntry>> new_schemas;
		try {
			auto &db = meta_transaction.UseDatabase(database);
			if (!HoldsAny(db.GetCatalog(), listed)) {
				continue;
			}
			new_schemas = db.GetCatalog().GetSchemas(context);
		} catch (const irs::SqlException &ex) {
			if (ex.Error().errcode == ERRCODE_QUERY_CANCELED) {
				throw;
			}
			LogSkippedListing(
			    context, absl::StrCat("database \"", SQLQuotedIdentifier::ToString(database->GetName()), "\""), ex);
			continue;
		} catch (const std::exception &ex) {
			LogSkippedListing(
			    context, absl::StrCat("database \"", SQLQuotedIdentifier::ToString(database->GetName()), "\""), ex);
			continue;
		}
		for (auto &schema : new_schemas) {
			if (retriever.Shows(schema.get())) {
				result.push_back(schema);
			}
		}
	}
	SDB_PARK_ONCE_ON_FAILURE("catalog_all_schemas_listed");
	absl::c_sort(result, [&](std::reference_wrapper<SchemaCatalogEntry> left_p, std::reference_wrapper<SchemaCatalogEntry> right_p) {
		auto &left = left_p.get();
		auto &right = right_p.get();
		auto left_rank = ListingRank(left.catalog);
		auto right_rank = ListingRank(right.catalog);
		if (left_rank != right_rank) {
			return left_rank < right_rank;
		}
		if (left.catalog.GetName() < right.catalog.GetName()) {
			return true;
		}
		if (left.catalog.GetName() == right.catalog.GetName()) {
			return left.name < right.name;
		}
		return false;
	});

	return result;
}

void Catalog::ScanListedEntries(const CatalogEntryRetriever &retriever, SchemaCatalogEntry &schema, CatalogType type,
                                const std::function<void(CatalogEntry &)> &callback) {
	auto &context = retriever.GetContext();
	std::vector<std::reference_wrapper<CatalogEntry>> entries;
	try {
		schema.Scan(context, type, [&](CatalogEntry &entry) { entries.push_back(entry); });
	} catch (const irs::SqlException &ex) {
		if (ex.Error().errcode == ERRCODE_QUERY_CANCELED) {
			throw;
		}
		LogSkippedListing(context,
		                  absl::StrCat("schema \"", SQLQuotedIdentifier::ToString(schema.catalog.GetName()), "\".\"",
		                               SQLQuotedIdentifier::ToString(schema.name), "\""),
		                  ex);
		return;
	} catch (const std::exception &ex) {
		LogSkippedListing(context,
		                  absl::StrCat("schema \"", SQLQuotedIdentifier::ToString(schema.catalog.GetName()), "\".\"",
		                               SQLQuotedIdentifier::ToString(schema.name), "\""),
		                  ex);
		return;
	}
	const auto view = retriever.View(schema);
	for (auto &entry : entries) {
		if (!retriever.Shows(entry.get(), view)) {
			continue;
		}
		try {
			callback(entry.get());
		} catch (const irs::SqlException &ex) {
			if (ex.Error().errcode == ERRCODE_QUERY_CANCELED) {
				throw;
			}
			LogSkippedListing(context,
			                  absl::StrCat("entry \"", SQLQuotedIdentifier::ToString(schema.catalog.GetName()), "\".\"",
			                               SQLQuotedIdentifier::ToString(schema.name), "\".\"",
			                               SQLQuotedIdentifier::ToString(entry.get().name), "\""),
			                  ex);
		} catch (const std::exception &ex) {
			LogSkippedListing(context,
			                  absl::StrCat("entry \"", SQLQuotedIdentifier::ToString(schema.catalog.GetName()), "\".\"",
			                               SQLQuotedIdentifier::ToString(schema.name), "\".\"",
			                               SQLQuotedIdentifier::ToString(entry.get().name), "\""),
			                  ex);
		}
	}
}

std::vector<std::reference_wrapper<CatalogEntry>> Catalog::GetAllEntries(const CatalogEntryRetriever &retriever,
                                                       CatalogType catalog_type) {
	std::vector<std::reference_wrapper<CatalogEntry>> result;
	auto schemas = GetAllSchemas(retriever, false, nullptr, {catalog_type});
	for (const auto &schema_ref : schemas) {
		ScanListedEntries(retriever, schema_ref.get(), catalog_type,
		                  [&](CatalogEntry &entry) { result.push_back(entry); });
	}
	return result;
}

void Catalog::AlterSchemaEntry(CatalogTransaction transaction, SchemaCatalogEntry &schema, AlterInfo &info) {
	THROW_SQL_ERROR(
	    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	    ERR_MSG("Altering schema ", SQLQuotedIdentifier::ToString(schema.name), " is not supported by this catalog"));
}

void Catalog::Alter(CatalogTransaction transaction, AlterInfo &info) {
	if (info.type == AlterType::ALTER_OWNED) {
		auto &system = GetSystemCatalog(transaction.GetContext());
		if (&system == this) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG(info.Cast<AlterOwnedInfo>().new_owner.empty() ? "DROP OWNED" : "REASSIGN OWNED",
			                        " is not supported by a ", GetCatalogType(), " catalog"));
		}
		system.Alter(system.GetCatalogTransaction(transaction.GetContext()), info);
		return;
	}
	if (info.type == AlterType::ALTER_SCHEMA) {
		auto &schema_info = info.Cast<AlterSchemaInfo>();
		auto schema = GetSchema(transaction, schema_info.SchemaPath(), info.if_not_found);
		if (!schema) {
			return;
		}
		return AlterSchema(transaction, *schema, schema_info);
	}
	if (info.GetCatalogType() == CatalogType::SCHEMA_ENTRY) {
		auto name = info.GetQualifiedName();
		name.StripCatalog();
		auto schema = GetSchema(NoCheck, transaction, name.Path(), info.if_not_found);
		if (!schema) {
			return;
		}
		return AlterSchemaEntry(transaction, *schema, info);
	}
	// ALTER FUNCTION ... RENAME TO ... cannot disambiguate scalar vs table
	// macro at parse time (mirrors the binder skip in Binder::Bind(AlterStatement)).
	// Dispatch to the schema without a type-specific lookup so the schema's
	// Alter implementation can resolve by name across function kinds.
	const bool is_rename_function = info.type == AlterType::ALTER_SCALAR_FUNCTION &&
	                                info.Cast<AlterScalarFunctionInfo>().alter_scalar_function_type ==
	                                    AlterScalarFunctionType::RENAME_SCALAR_FUNCTION;
	if (transaction.HasContext() && !is_rename_function) {
		CatalogEntryRetriever retriever(NoCheck, transaction.GetContext());
		EntryLookupInfo lookup_info(info.GetCatalogType(), info.GetQualifiedName());
		auto lookup = LookupEntry(retriever, lookup_info, info.if_not_found);
		if (!lookup.Found()) {
			return;
		}
		return lookup.schema->Alter(transaction, info);
	}
	D_ASSERT(is_rename_function || info.if_not_found == OnEntryNotFound::THROW_EXCEPTION);
	if (is_rename_function && info.GetQualifiedName().Schema().empty()) {
		auto default_schema = GetDefaultSchema();
		return GetSchema(transaction, default_schema ? *default_schema : Identifier(DEFAULT_SCHEMA))
		    .Alter(transaction, info);
	}
	auto &schema = GetEntrySchema(transaction, info.GetQualifiedName());
	return schema.Alter(transaction, info);
}

void Catalog::Alter(ClientContext &context, AlterInfo &info) {
	Alter(GetCatalogTransaction(context), info);
}

void Catalog::ScanSubjects(CatalogTransaction transaction, CatalogEntry &entry,
                           absl::FunctionRef<void(CatalogEntry &)> callback) {
}

void Catalog::ScanIndexes(ClientContext &context, const TableCatalogEntry &table,
                          absl::FunctionRef<void(IndexCatalogEntry &)> callback) {
	table.ParentSchema(context).Scan(context, CatalogType::INDEX_ENTRY, [&](CatalogEntry &entry) {
		auto &index = entry.Cast<IndexCatalogEntry>();
		if (index.table_oid == table.oid) {
			callback(index);
		}
	});
}

void Catalog::AssignOwner(ClientContext &context, Permissions &permissions, CatalogType objtype,
                          optional_ptr<SchemaCatalogEntry> schema, idx_t owner) {
	if (GetAttached().ForeignServer().IsValid()) {
		return;
	}
	if (auto &roles = context.security.snapshot; roles && !roles->Access(owner)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT), ERR_MSG("role ", owner, " was concurrently dropped"));
	}
	auto &system = GetSystemCatalog(context);
	auto entry = system.LookupEntry(system.GetCatalogTransaction(context), CatalogType::DATABASE_ENTRY, GetName());
	permissions.AssignOwner(owner, objtype,
	                        entry ? entry->Cast<DatabaseEntry>().DefaultAcls() : std::span<const DefaultAcl>(),
	                        schema ? optional_idx(schema->oid) : optional_idx());
}

optional_ptr<CatalogEntry> Catalog::PlacementTablespace(ClientContext &context, const CreateInfo &info,
                                                        optional_ptr<const CatalogEntry> indexed) {
	return nullptr;
}

void Catalog::RequireSubscription(ClientContext &context, const RoleAccess &role, const CreateSubscriptionInfo &info) {
}

void Catalog::RequireSubscription(ClientContext &context, const RoleAccess &role, CatalogEntry &subscription,
                                  optional_ptr<const AlterSubscriptionInfo> alter) {
}

catalog_entry_vector_t Catalog::OwnedEntries(CatalogTransaction transaction, const CatalogEntry &owner) {
	return catalog_entry_vector_t();
}

optional_ptr<CatalogEntry> Catalog::OwnerOf(CatalogTransaction transaction, CatalogEntry &owned) {
	return nullptr;
}

void Catalog::ScanOwned(CatalogTransaction transaction, const std::function<void(CatalogEntry &)> &callback) {
}

void Catalog::DropEntries(ClientContext &context, const catalog_entry_vector_t &entries,
                          catalog_entry_map_t<std::vector<DropInfo>> &drops) {
	for (auto &entry : entries) {
		for (auto &drop : drops[entry]) {
			DropEntry(context, drop);
		}
	}
}

ErrorData Catalog::SupportsCreateTable(BoundCreateTableInfo &info) {
	auto &base = info.Base().Cast<CreateTableInfo>();
	if (!base.partition_keys.empty()) {
		return ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                  ERR_MSG("PARTITIONED BY is not supported for tables in a ", GetCatalogType(), " catalog"));
	}
	if (!base.sort_keys.empty()) {
		return ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                  ERR_MSG("SORTED BY is not supported for tables in a ", GetCatalogType(), " catalog"));
	}
	if (!base.options.empty()) {
		return ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                  ERR_MSG("WITH clause is not supported for tables in a ", GetCatalogType(), " catalog"));
	}
	if (!base.tablespace.empty()) {
		return ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                  ERR_MSG("TABLESPACE is not supported for tables in a ", GetCatalogType(), " catalog"));
	}
	return ErrorData();
}

ErrorData Catalog::SupportsCreateSchema(CreateSchemaInfo &info) {
	if (!info.options.empty()) {
		return ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                  ERR_MSG("WITH clause is not supported for schemas in a ", GetCatalogType(), " catalog"));
	}
	return ErrorData();
}

void Catalog::AlterSchema(CatalogTransaction transaction, SchemaCatalogEntry &schema, AlterSchemaInfo &info) {
	switch (info.alter_schema_type) {
	case AlterSchemaType::SET_SCHEMA_OPTIONS:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("SET (<options>) is not supported for schemas in a ", GetCatalogType(), " catalog"));
	case AlterSchemaType::RESET_SCHEMA_OPTIONS:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("RESET (<options>) is not supported for schemas in a ", GetCatalogType(), " catalog"));
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unrecognized alter schema type!"));
	}
}

std::optional<Identifier> Catalog::GetDefaultSchema() const {
	return Identifier(DEFAULT_SCHEMA);
}

//! Whether this catalog has a default table. Catalogs with a default table can be queries by their catalog name
bool Catalog::HasDefaultTable() const {
	return !default_table.empty();
}

void Catalog::SetDefaultTable(const Identifier &schema, const Identifier &name) {
	default_table = name;
	default_table_schema = schema;
}

Identifier Catalog::GetDefaultTable() const {
	return default_table;
}

Identifier Catalog::GetDefaultTableSchema() const {
	return !default_table_schema.empty() ? default_table_schema : DEFAULT_SCHEMA;
}

void Catalog::Verify() {
}

bool Catalog::IsSystemCatalog() const {
	return db.IsSystem();
}

bool Catalog::IsTemporaryCatalog() const {
	return db.IsTemporary();
}

void Catalog::Initialize(optional_ptr<ClientContext> context, bool load_builtin) {
	Initialize(load_builtin);
}

void Catalog::FinalizeLoad(optional_ptr<ClientContext> context) {
}

void Catalog::VerifyColumnCompression(ClientContext &context, const CreateTableInfo &info,
                                      const ColumnDefinition &column, const LogicalType &type) const {
	if (column.CompressionType() != CompressionType::COMPRESSION_AUTO) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Can't compress column ", SQLQuotedIdentifier::ToString(column.Name()),
		                        " using compression type '", CompressionTypeToString(column.CompressionType()),
		                        "', compression is only available on SereneDB tables"));
	}
	if (column.CompressionLevel() != 0) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Can't set compression_level on column ", SQLQuotedIdentifier::ToString(column.Name()),
		                        ", compression options are only available on SereneDB tables"));
	}
}

void Catalog::OnDetach(ClientContext &context) {
}

bool Catalog::HasConflictingAttachOptions(const std::string &path, const AttachOptions &options) {
	const auto catalog_type = GetCatalogType();
	return GetDBPath() != path || !absl::EqualsIgnoreCase(StorageExtension::ApplyAlias(catalog_type),
	                                                      StorageExtension::ApplyAlias(options.db_type));
}

} // namespace duckdb
