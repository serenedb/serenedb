#include "iresearch/main/database_manager.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_search_path.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/external_resources_manager.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/database_path_and_type.hpp"
#include "iresearch/parser/parsed_data/alter_database_info.hpp"
#include "iresearch/storage/storage_extension.hpp"
#include "iresearch/storage/storage_info.hpp"
#include "iresearch/common/enums/on_entry_not_found.hpp"
#include "iresearch/transaction/meta_transaction.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/transaction/transaction_manager.hpp"

#include <absl/strings/match.h>

namespace duckdb {

DatabaseManager::DatabaseManager(DatabaseInstance &db)
    : db(db), case_sensitive_names(DBConfig::GetConfig(db).options.case_sensitive_database_names),
      databases(0, IdentifierHashFunction(case_sensitive_names), IdentifierEquality(case_sensitive_names)),
      next_oid(FIRST_OID), next_system_oid(FIRST_SYSTEM_OID), current_query_number(1), current_transaction_id(0),
      remote_catalog_count(0) {
	system = std::make_shared<AttachedDatabase>(db);
}

DatabaseManager::~DatabaseManager() {
}

idx_t DatabaseManager::NextSystemOid(idx_t count) {
	auto oid = next_system_oid.fetch_add(count, std::memory_order_relaxed);
	D_ASSERT(oid + count <= FIRST_OID);
	return oid;
}

void DatabaseManager::InitializeSystemCatalog() {
	// The SYSTEM_DATABASE has no persistent storage.
	system->Initialize();
}

optional_ptr<AttachedDatabase> DatabaseManager::GetDatabase(ClientContext &context, const Identifier &name) {
	auto &meta_transaction = MetaTransaction::Get(context);
	// first check if we have a local reference to this database already
	auto database = meta_transaction.GetReferencedDatabase(name);
	if (database) {
		// we do! return it
		return database;
	}
	absl::MutexLock guard(databases_lock);
	std::shared_ptr<AttachedDatabase> db;
	if (name == TEMP_CATALOG) {
		db = context.client_data->temporary_objects;
	} else {
		db = GetDatabaseInternal(guard, name);
	}
	if (!db) {
		return nullptr;
	}
	return meta_transaction.UseDatabase(db);
}

std::shared_ptr<AttachedDatabase> DatabaseManager::GetDatabase(const Identifier &name) {
	absl::MutexLock guard(databases_lock);
	return GetDatabaseInternal(guard, name);
}

std::shared_ptr<AttachedDatabase> DatabaseManager::GetDatabaseInternal(const absl::MutexLock &, const Identifier &name) {
	auto entry = databases.find(name);
	if (entry == databases.end()) {
		// not found
		return nullptr;
	}
	return entry->second;
}

bool DatabaseManager::IsReservedName(const Identifier &name) const {
	return name == TEMP_CATALOG;
}

std::shared_ptr<AttachedDatabase> DatabaseManager::AttachDatabase(ClientContext &context, AttachInfo &info,
                                                             AttachOptions &options) {
	// a storage extension named by an explicit TYPE interprets the path itself (e.g. as a connection URI)
	// so a remote-looking path only implies a remote file (read-only) otherwise
	bool explicit_storage_type = !options.db_type.empty() && !absl::EqualsIgnoreCase(options.db_type, "duckdb");
	if (!explicit_storage_type && FileSystem::IsRemoteFile(info.path)) {
		if (options.access_mode == AccessMode::AUTOMATIC) {
			// Attaching of remote files gets bumped to READ_ONLY
			// This is due to the fact that on most (all?) remote files writes to DB are not available
			// and having this raised later is not super helpful
			options.access_mode = AccessMode::READ_ONLY;
		}
	}

	// for IGNORE / REPLACE ON CONFLICT - first look for an existing entry
	if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ||
	    info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		// constant-time lookup in the catalog for the db name
		auto existing_db = GetDatabase(info.name);
		if (existing_db) {
			if ((existing_db->IsReadOnly() && options.access_mode == AccessMode::READ_WRITE) ||
			    (!existing_db->IsReadOnly() && options.access_mode == AccessMode::READ_ONLY)) {
				auto existing_mode = existing_db->IsReadOnly() ? AccessMode::READ_ONLY : AccessMode::READ_WRITE;
				auto existing_mode_str = magic_enum::enum_name(existing_mode);
				auto attached_mode = magic_enum::enum_name(options.access_mode);
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_DATABASE),
				                ERR_MSG("Database ", SQLQuotedIdentifier::ToString(info.name), " is already attached in ",
				                        existing_mode_str, " mode, cannot re-attach in ", attached_mode, " mode"));
			}
			if (!options.default_table.Name().empty()) {
				existing_db->GetCatalog().SetDefaultTable(options.default_table.Schema(), options.default_table.Name());
			}
			if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
				// allow custom catalogs to override this behavior
				if (!existing_db->GetCatalog().HasConflictingAttachOptions(info.path, options)) {
					return existing_db;
				}
			} else {
				return existing_db;
			}
		}
	}

	auto &config = DBConfig::GetConfig(context);
	if (!options.create_catalog) {
		GetDatabaseType(context, info, config, options);
	}
	if (IsReservedName(info.name)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_RESERVED_NAME),
		                ERR_MSG("Attached database name ", SQLQuotedIdentifier::ToString(info.name),
		                        " cannot be used because it is a reserved name"));
	}

	// now create the attached database
	auto &db = DatabaseInstance::GetDatabase(context);
	auto attached_db = db.CreateAttachedDatabase(context, info, options);

	//! Initialize the database.
	if (options.is_main_database) {
		attached_db->SetInitialDatabase();
		attached_db->Initialize(context);
	} else {
		attached_db->Initialize(context);
		if (!options.default_table.Name().empty()) {
			attached_db->GetCatalog().SetDefaultTable(options.default_table.Schema(), options.default_table.Name());
		}
		attached_db->FinalizeLoad(context);
	}

	auto name = attached_db->GetName();
	return FinalizeAttach(context, info, std::move(attached_db), name);
}

std::shared_ptr<AttachedDatabase> DatabaseManager::FinalizeAttach(ClientContext &context, AttachInfo &info,
                                                             std::shared_ptr<AttachedDatabase> attached_db,
                                                             const Identifier &name) {
	std::shared_ptr<AttachedDatabase> detached_db;
	{
		absl::MutexLock guard(databases_lock);
		auto entry = databases.emplace(name, attached_db);
		if (!entry.second) {
			if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
				// override existing entry
				detached_db = std::move(entry.first->second);
				databases[name] = attached_db;
			} else if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
				// this is where the name is actually claimed, so it is where IF NOT EXISTS has to give
				// way: another attach may have taken it since we looked
				return entry.first->second;
			} else {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_DATABASE),
				                ERR_MSG("Failed to attach database: database with name ", SQLQuotedIdentifier::ToString(name),
				                        " already exists"));
			}
		}
	}
	auto &meta_transaction = MetaTransaction::Get(context);
	if (detached_db) {
		if (detached_db->GetCatalog().Supports(RemoteCapability::IS_REMOTE)) {
			--remote_catalog_count;
		}
		meta_transaction.DetachDatabase(*detached_db);
		attached_db->SetReplaced(std::move(detached_db));
	}
	if (attached_db->GetCatalog().Supports(RemoteCapability::IS_REMOTE)) {
		++remote_catalog_count;
	}
	auto &db_ref = meta_transaction.UseDatabase(attached_db);
	system->GetTransactionManager().PushAttach(Transaction::Get(context, *system), db_ref);
	return db_ref.shared_from_this();
}

void DatabaseManager::DetachDatabase(ClientContext &context, const Identifier &name, OnEntryNotFound if_not_found,
                                     bool allow_default_database) {
	if (!allow_default_database && TryGetDefaultDatabase(context) == name) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_IN_USE),
		                ERR_MSG("Cannot detach database ", SQLQuotedIdentifier::ToString(name),
		                        " because it is the default database. Select a different database using `USE` to allow "
		                        "detaching this database"));
	}

	auto attached_db = DetachInternal(name);
	if (!attached_db) {
		if (if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
			                ERR_MSG("Failed to detach database with name ", SQLQuotedIdentifier::ToString(name),
			                        ": database not found"));
		}
		return;
	}

	auto deleter = attached_db->ExtractDeleter();
	attached_db->OnDetach(context);

	// DetachInternal removes the AttachedDatabase from the list of databases that can be referenced.
	AttachedDatabase::InvokeCloseIfLastReference(attached_db, context);

	// Tear down the owned external resource last (runs SQL): the detach itself is complete either way,
	// and a teardown failure surfaces with instructions to retry it manually.
	if (deleter) {
		deleter->Delete();
	}
}

void DatabaseManager::AddPendingTeardown(std::unique_ptr<ResourceDeleter> deleter) {
	absl::MutexLock guard(pending_teardowns_lock);
	pending_teardowns.push_back(std::move(deleter));
}

void DatabaseManager::DetachResourceBorrowers(ClientContext &context, const std::string &resource_name) {
	std::vector<Identifier> to_detach;
	{
		absl::MutexLock guard(databases_lock);
		for (auto &entry : databases) {
			// Both sides come from ColId -> Identifier::GetIdentifierName(), matching how the manager keys names.
			if (entry.second->GetBorrowedResourceName() == resource_name) {
				to_detach.push_back(entry.second->GetName());
			}
		}
	}
	// Detach outside the lock: DetachDatabase takes databases_lock itself. A borrowed attachment binds no
	// deleter, so this runs no teardown -- the resource is already gone.
	for (auto &name : to_detach) {
		try {
			DetachDatabase(context, name, OnEntryNotFound::RETURN_NULL);
		} catch (std::exception &) {
			// Best-effort: DETACH refuses a connection's default database, and DESTROY goes through anyway.
			// Deliberately not marked invalid -- ValidChecker would then throw for every statement
			// resolving through it, including the USE and DETACH needed to recover.
		}
	}
}

void DatabaseManager::Alter(ClientContext &context, AlterInfo &info) {
	auto &db_info = info.Cast<AlterDatabaseInfo>();

	switch (db_info.alter_database_type) {
	case AlterDatabaseType::RENAME_DATABASE: {
		auto &rename_info = db_info.Cast<RenameDatabaseInfo>();
		RenameDatabase(context, db_info.GetQualifiedName().Catalog(), rename_info.new_name, db_info.if_not_found);
		break;
	}
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unsupported ALTER DATABASE operation"));
	}
}

void DatabaseManager::RenameDatabase(ClientContext &context, const Identifier &old_name, const Identifier &new_name,
                                     OnEntryNotFound if_not_found) {
	if (IsReservedName(new_name)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_RESERVED_NAME),
		                ERR_MSG("Database name ", SQLQuotedIdentifier::ToString(new_name),
		                        " cannot be used because it is a reserved name"));
	}
	if (GetDefaultDatabase(context) == old_name) {
		// Renaming the connected database (e.g. the serenedb facade catalog) would
		// leave every session routing to a name that no longer exists. Match PG.
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("current database cannot be renamed"));
	}

	std::shared_ptr<AttachedDatabase> attached_db;
	{
		absl::MutexLock guard(databases_lock);
		auto old_entry = databases.find(old_name);
		if (old_entry == databases.end()) {
			if (if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
				                ERR_MSG("Failed to rename database ", SQLQuotedIdentifier::ToString(old_name),
				                        ": database not found"));
			}
			return;
		}

		auto new_entry = databases.find(new_name);
		if (new_entry != databases.end()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_DATABASE),
			                ERR_MSG("Failed to rename database ", SQLQuotedIdentifier::ToString(old_name), " to ",
			                        SQLQuotedIdentifier::ToString(new_name),
			                        ": database with new name already exists"));
		}

		attached_db = old_entry->second;
		databases.erase(old_entry);
		attached_db->SetName(new_name);
		databases[new_name] = attached_db;
		if (default_database == old_name) {
			default_database = new_name;
		}
	}
}

std::shared_ptr<AttachedDatabase> DatabaseManager::DetachInternal(const Identifier &name) {
	std::shared_ptr<AttachedDatabase> attached_db;
	{
		absl::MutexLock guard(databases_lock);
		auto entry = databases.find(name);
		if (entry == databases.end()) {
			return nullptr;
		}
		attached_db = std::move(entry->second);
		databases.erase(entry);
		if (default_database == name) {
			// Fall back to the oldest remaining database (OIDs are assigned in attach order)
			// Arguably, this should not be required - we should just leave the default database unset.
			// The default used to be defined as the oldest attached database, so detaching the current default changed
			// the new default to "unset". Keep the previous observable behavior rather than leave new connections
			// without a default db, since SQL has no way to set the default database at the instance level.
			default_database = Identifier();
			idx_t oldest_oid = DConstants::INVALID_INDEX;
			for (auto &other : databases) {
				if (other.second->oid < oldest_oid) {
					oldest_oid = other.second->oid;
					default_database = other.first;
				}
			}
		}
	}
	if (attached_db && attached_db->GetCatalog().Supports(RemoteCapability::IS_REMOTE)) {
		--remote_catalog_count;
	}
	return attached_db;
}

static void DetachAtTransactionEnd(DatabaseManager &manager, optional_ptr<ClientContext> context,
                                   AttachedDatabase &database) {
	auto deleter = database.ExtractDeleter();
	if (context) {
		database.OnDetach(*context);
	}
	if (deleter) {
		manager.AddPendingTeardown(std::move(deleter));
	}
}

void DatabaseManager::CommitAttach(optional_ptr<ClientContext> context, AttachedDatabase &db) {
	if (auto replaced = db.TakeReplaced()) {
		DetachAtTransactionEnd(*this, context, *replaced);
	}
}

void DatabaseManager::RollbackAttach(optional_ptr<ClientContext> context, AttachedDatabase &db) {
	auto replaced = db.TakeReplaced();
	std::shared_ptr<AttachedDatabase> reverted;
	if (!replaced) {
		reverted = DetachInternal(db.GetName());
	} else {
		{
			absl::MutexLock guard(databases_lock);
			reverted = std::exchange(databases[replaced->GetName()], replaced);
		}
		if (reverted && reverted->GetCatalog().Supports(RemoteCapability::IS_REMOTE)) {
			--remote_catalog_count;
		}
		if (replaced->GetCatalog().Supports(RemoteCapability::IS_REMOTE)) {
			++remote_catalog_count;
		}
	}
	if (reverted) {
		DetachAtTransactionEnd(*this, context, *reverted);
	}
}

idx_t DatabaseManager::ApproxDatabaseCount() {
	absl::MutexLock guard(databases_lock);
	return databases.size();
}

std::vector<std::string> DatabaseManager::GetAttachedDatabasePaths() {
	std::vector<std::string> result;
	absl::MutexLock guard(databases_lock);
	for (auto &entry : databases) {
		auto &db_ref = *entry.second;
		auto &catalog = db_ref.GetCatalog();
		if (catalog.InMemory() || catalog.IsSystemCatalog()) {
			continue;
		}
		auto path = catalog.GetDBPath();
		if (path.empty()) {
			continue;
		}
		result.push_back(std::move(path));
	}
	return result;
}

void DatabaseManager::GetDatabaseType(ClientContext &context, AttachInfo &info, const DBConfig &config,
                                      AttachOptions &options) {
	// Test if the database is a DuckDB database file.
	if (absl::EqualsIgnoreCase(options.db_type, "duckdb")) {
		options.db_type = "";
		return;
	}

	// Try to extract the database type from the path.
	if (options.db_type.empty()) {
		auto &fs = FileSystem::GetFileSystem(context);
		DBPathAndType::CheckMagicBytes(context, fs, info.path, options.db_type);
	}

	if (options.db_type.empty()) {
		return;
	}

	if (!StorageExtension::Find(config, options.db_type)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
		                ERR_MSG("Unrecognized storage type \"", options.db_type, "\""));
	}
}

Identifier DatabaseManager::GetDefaultDatabase(ClientContext &context) {
	auto result = TryGetDefaultDatabase(context);
	if (!IsInvalidCatalog(result)) {
		return result;
	}
	auto &connected_with = ClientData::Get(context).default_database;
	if (!IsInvalidCatalog(connected_with)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
		                ERR_MSG("The default database ", SQLQuotedIdentifier::ToString(connected_with),
		                        " has been detached: select another database using `USE`"));
	}
	// Reachable on an instance created without a database (DuckDB::CreateEmpty).
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
	                ERR_MSG("No database is attached: attach one with ATTACH before referring to a database"));
}

Identifier DatabaseManager::TryGetDefaultDatabase(ClientContext &context) {
	auto &client_data = ClientData::Get(context);
	auto &default_entry = client_data.catalog_search_path->GetDefault();
	if (!IsInvalidCatalog(default_entry.GetCatalog())) {
		return default_entry.GetCatalog();
	}
	auto &manager = DatabaseManager::Get(context);
	// Callable outside a transaction: only consult the transaction's references when one is active.
	const bool in_transaction = context.transaction.HasActiveTransaction();
	if (!IsInvalidCatalog(client_data.default_database)) {
		// still the default while attached, or while this transaction still references it
		if (manager.GetDatabase(client_data.default_database)) {
			return client_data.default_database;
		}
		if (in_transaction && MetaTransaction::Get(context).GetReferencedDatabase(client_data.default_database)) {
			return client_data.default_database;
		}
		return Identifier();
	}
	if (in_transaction && !manager.HasAttachedDatabase()) {
		auto modified_database = MetaTransaction::Get(context).ModifiedDatabase();
		if (modified_database) {
			return modified_database->GetName();
		}
	}
	return Identifier();
}

Identifier DatabaseManager::GetDefaultDatabase() {
	absl::MutexLock guard(databases_lock);
	return default_database;
}

void DatabaseManager::SetDefaultDatabase(const Identifier &name) {
	absl::MutexLock guard(databases_lock);
	if (!IsInvalidCatalog(name) && databases.find(name) == databases.end()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
		                ERR_MSG("Cannot make database ", SQLQuotedIdentifier::ToString(name),
		                        " the default database: it is not attached"));
	}
	default_database = name;
}

std::vector<std::shared_ptr<AttachedDatabase>> DatabaseManager::GetDatabases(ClientContext &context,
                                                                   const optional_idx max_db_count) {
	std::vector<std::shared_ptr<AttachedDatabase>> result;

	absl::MutexLock guard(databases_lock);
	idx_t count = 2;
	for (auto &entry : databases) {
		if (max_db_count.IsValid() && count >= max_db_count.GetIndex()) {
			break;
		}
		if (const auto owner = entry.second->Owner();
		    owner.IsValid() && owner.GetIndex() != context.GetConnectionId()) {
			continue;
		}
		result.push_back(entry.second);
		count++;
	}
	if (!max_db_count.IsValid() || max_db_count.GetIndex() >= 1) {
		result.push_back(system);
	}
	if (!max_db_count.IsValid() || max_db_count.GetIndex() >= 2) {
		result.push_back(context.client_data->temporary_objects);
	}

	return result;
}

std::vector<std::shared_ptr<AttachedDatabase>> DatabaseManager::GetDatabases() {
	std::vector<std::shared_ptr<AttachedDatabase>> result;

	absl::MutexLock guard(databases_lock);
	for (auto &entry : databases) {
		result.push_back(entry.second);
	}
	result.push_back(system);
	return result;
}

void DatabaseManager::ResetDatabases() {
	auto shared_db_pointers = GetDatabases();
	for (auto &entry : shared_db_pointers) {
		entry->Close();
		entry.reset();
	}
}

Catalog &DatabaseManager::GetSystemCatalog() {
	D_ASSERT(system);
	return system->GetCatalog();
}

} // namespace duckdb
