#include "iresearch/main/database_manager.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_search_path.hpp"
#include "iresearch/common/storage_compatibility.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/external_resources_manager.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/database_path_and_type.hpp"
#include "iresearch/main/extension_helper.hpp"
#include "iresearch/parser/parsed_data/alter_database_info.hpp"
#include "iresearch/storage/storage_extension.hpp"
#include "iresearch/storage/storage_info.hpp"
#include "iresearch/storage/storage_manager.hpp"
#include "iresearch/transaction/duck_transaction.hpp"
#include "iresearch/transaction/duck_transaction_manager.hpp"
#include "iresearch/common/enums/on_entry_not_found.hpp"
#include "iresearch/transaction/meta_transaction.hpp"

namespace duckdb {

DatabaseManager::DatabaseManager(DatabaseInstance &db)
    : db(db), case_sensitive_names(DBConfig::GetConfig(db).options.case_sensitive_database_names),
      databases(0, IdentifierHashFunction(case_sensitive_names), IdentifierEquality(case_sensitive_names)),
      next_oid(FIRST_OID), next_system_oid(FIRST_SYSTEM_OID), current_query_number(1), current_transaction_id(0),
      remote_catalog_count(0) {
	system = make_shared_ptr<AttachedDatabase>(db);
	auto &config = DBConfig::GetConfig(db);
	path_manager = config.path_manager;
	if (!path_manager) {
		// no shared path manager
		path_manager = make_shared_ptr<DatabaseFilePathManager>();
	}
}

DatabaseManager::~DatabaseManager() {
}

DatabaseManager &DatabaseManager::Get(AttachedDatabase &db) {
	return DatabaseManager::Get(db.GetDatabase());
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

void DatabaseManager::FinalizeStartup() {
	auto dbs = GetDatabases();
	for (auto &db : dbs) {
		db->FinalizeLoad(nullptr);
	}
}

optional_ptr<AttachedDatabase> DatabaseManager::GetDatabase(ClientContext &context, const Identifier &name) {
	auto &meta_transaction = MetaTransaction::Get(context);
	// first check if we have a local reference to this database already
	auto database = meta_transaction.GetReferencedDatabase(name);
	if (database) {
		// we do! return it
		return database;
	}
	lock_guard<mutex> guard(databases_lock);
	shared_ptr<AttachedDatabase> db;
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

shared_ptr<AttachedDatabase> DatabaseManager::GetDatabase(const Identifier &name) {
	lock_guard<mutex> guard(databases_lock);
	return GetDatabaseInternal(guard, name);
}

shared_ptr<AttachedDatabase> DatabaseManager::GetDatabaseInternal(const lock_guard<mutex> &, const Identifier &name) {
	if (name == SYSTEM_CATALOG && system->GetCatalog().IsDuckCatalog()) {
		return system;
	}
	auto entry = databases.find(name);
	if (entry == databases.end()) {
		// not found
		return nullptr;
	}
	return entry->second;
}

bool RequiresTrackingAttaches(const string &path, const string &db_type) {
	// we need to track attaches for file-based duckdb databases
	if (!db_type.empty() && !StringUtil::CIEquals(db_type, "duckdb")) {
		// not duckdb - don't track
		return false;
	}
	if (path.empty() || path == IN_MEMORY_PATH) {
		// in-memory - don't track
		return false;
	}
	// file-based duckdb - track
	return true;
}

bool DatabaseManager::IsReservedName(const Identifier &name) const {
	if (system->GetCatalog().IsDuckCatalog()) {
		return AttachedDatabase::NameIsReserved(name);
	}
	return name == TEMP_CATALOG;
}

// a re-attach hands back the database that already has the file open, so it has to keep the options it
// was opened with
static void VerifyReattachOptions(AttachedDatabase &database, const AttachInfo &info, const AttachOptions &options) {
	if (DatabaseManager::Get(database).IsReservedName(info.name)) {
		throw BinderException("Attached database name \"%s\" cannot be used because it is a reserved name",
		                      info.name.GetIdentifierName());
	}
	if (options.vacuum_rebuild_indexes_threshold.IsValid()) {
		auto previous_setting = database.GetVacuumRebuildIndexThreshold();
		auto new_setting = options.vacuum_rebuild_indexes_threshold.GetIndex();
		if (previous_setting != new_setting) {
			throw BinderException("Cannot re-attach with a different vacuum_rebuild_indexes setting "
			                      "(previous: %d, new: %d)",
			                      previous_setting, new_setting);
		}
	}
	if (database.GetCatalog().HasConflictingAttachOptions(info.path, options)) {
		throw BinderException("Cannot attach %s - the database file \"%s\" is already attached with "
		                      "different options",
		                      info.name, info.path);
	}
}

// InsertDatabasePath claims the path entry before we know whether the re-attach goes through
struct ReuseClaim {
	ReuseClaim(DatabaseFilePathManager &path_manager, DatabaseManager &manager, const string &path)
	    : path_manager(path_manager), manager(manager), path(path) {
	}
	~ReuseClaim() {
		if (!committed) {
			path_manager.ReleaseReuse(path);
		}
	}

	void Commit(const Identifier &name) {
		path_manager.CommitReuse(manager, path, name);
		committed = true;
	}

	DatabaseFilePathManager &path_manager;
	DatabaseManager &manager;
	const string &path;
	bool committed = false;
};

shared_ptr<AttachedDatabase> DatabaseManager::AttachDatabase(ClientContext &context, AttachInfo &info,
                                                             AttachOptions &options) {
	string extension = "";
	// a storage extension named by an explicit TYPE interprets the path itself (e.g. as a connection URI)
	// so a remote-looking path only implies a remote file (read-only, requiring e.g. httpfs) otherwise
	bool explicit_storage_type = !options.db_type.empty() && !StringUtil::CIEquals(options.db_type, "duckdb");
	if (!explicit_storage_type && FileSystem::IsRemoteFile(info.path, extension)) {
		if (options.access_mode == AccessMode::AUTOMATIC) {
			// Attaching of remote files gets bumped to READ_ONLY
			// This is due to the fact that on most (all?) remote files writes to DB are not available
			// and having this raised later is not super helpful
			options.access_mode = AccessMode::READ_ONLY;
		}
	}
	bool requires_tracking_attaches = RequiresTrackingAttaches(info.path, options.db_type);
	if (requires_tracking_attaches) {
		// canonicalize the path to the database
		auto &fs = FileSystem::GetFileSystem(context);
		info.path = fs.CanonicalizePath(info.path);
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
				auto existing_mode_str = EnumUtil::ToString(existing_mode);
				auto attached_mode = EnumUtil::ToString(options.access_mode);
				throw BinderException("Database %s is already attached in %s mode, cannot re-attach in %s mode",
				                      info.name, existing_mode_str, attached_mode);
			}
			if (!options.default_table.Name().empty()) {
				existing_db->GetCatalog().SetDefaultTable(options.default_table.Schema(), options.default_table.Name());
			}
			if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
				// we require the vacuuming threshold for indexed tables to be the same as the already attached db
				if (options.vacuum_rebuild_indexes_threshold.IsValid()) {
					auto previous_setting = existing_db->GetVacuumRebuildIndexThreshold();
					auto new_setting = options.vacuum_rebuild_indexes_threshold.GetIndex();
					if (previous_setting != new_setting) {
						throw BinderException("Cannot re-attach with a different vacuum_rebuild_indexes setting "
						                      "(previous: %d, new: %d)",
						                      previous_setting, new_setting);
					}
				}
				// allow custom catalogs to override this behavior
				if (!existing_db->GetCatalog().HasConflictingAttachOptions(info.path, options)) {
					return existing_db;
				}
			} else {
				return existing_db;
			}
		}
	}

	if (requires_tracking_attaches) {
		// Start timing the ATTACH-delay step.
		auto timer = context.client_data->profiler->StartTimer<MetricStorageWaitingToAttachLatency>();
		// Start trying to attach.
		InsertDatabasePathResult insert_result;
		for (;;) {
			insert_result = InsertDatabasePath(info, options);
			if (insert_result == InsertDatabasePathResult::REUSE_EXISTING) {
				if (auto reattached = ReattachDatabase(context, info, options)) {
					timer.EndTimer();
					return reattached;
				}
				path_manager->WaitForRelease(info.path, context);
				continue;
			}
			if (insert_result == InsertDatabasePathResult::CLOSING) {
				path_manager->WaitForRelease(info.path, context);
				continue;
			}
			if (insert_result != InsertDatabasePathResult::ALREADY_EXISTS) {
				break;
			}
			// database with this name and path already exists
			// first check if it exists within this transaction
			auto &meta_transaction = MetaTransaction::Get(context);
			if (auto existing_db = meta_transaction.GetReferencedDatabaseOwning(info.name)) {
				// it does! return it
				return existing_db;
			}

			// ... but it might not be done attaching yet!
			// verify the database has actually finished attaching prior to returning
			lock_guard<mutex> guard(databases_lock);
			auto entry = databases.find(info.name);
			if (entry != databases.end()) {
				// The database ACTUALLY exists, so we return it.
				return entry->second;
			}
			context.InterruptCheck();
		}
		// Returning in the loop above will also end the timer, otherwise, do it explicitly here.
		timer.EndTimer();
	}
	auto &config = DBConfig::GetConfig(context);
	if (!options.create_catalog) {
		GetDatabaseType(context, info, config, options);
	}
	if (!options.db_type.empty()) {
		// we only need to prevent duplicate opening of DuckDB files
		// if this is not a DuckDB file but e.g. a CSV or Parquet file, we don't need to do this duplicate protection
		options.stored_database_path.reset();
	} else if (auto entry = options.options.find("storage_version"); entry != options.options.end()) {
		auto version = StorageCompatibility::FromString(entry->second.ToString()).storage_version;
		if (IsSereneDBStorageVersion(version)) {
			throw InvalidInputException("Cannot attach \"%s\" at storage version %s: a SereneDB storage version is for "
			                            "SereneDB databases, a DuckDB database takes a DuckDB storage version",
			                            info.path, entry->second.ToString());
		}
	}
	if (IsReservedName(info.name)) {
		throw BinderException("Attached database name %s cannot be used because it is a reserved name", info.name);
	}
	if (!extension.empty()) {
		if (!ExtensionHelper::TryAutoLoadExtension(context, extension)) {
			throw MissingExtensionException("Attaching path '%s' requires extension '%s' to be loaded", info.path,
			                                extension);
		}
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
	// record the owner of the path, so a re-attach while its detach cleanup is pending finds it
	path_manager->SetDatabase(info.path, attached_db);

	auto name = attached_db->GetName();
	return FinalizeAttach(context, info, std::move(attached_db), name);
}

shared_ptr<AttachedDatabase> DatabaseManager::ReattachDatabase(ClientContext &context, AttachInfo &info,
                                                               AttachOptions &options) {
	auto database = std::move(options.reused_database);
	ReuseClaim claim(*path_manager, *this, info.path);
	if (!database->TryReuse()) {
		// the database finished closing while we were attaching - its path entry is about to go
		return nullptr;
	}
	if (options.borrow_open_database) {
		return database;
	}
	if (database->GetName() != info.name ||
	    (database->OpenedReadOnly() && options.access_mode != AccessMode::READ_ONLY)) {
		if (MetaTransaction::Get(context).ReferencesDatabase(*database)) {
			throw ResourceInUseException("Unique file handle conflict: Cannot attach %s - the database file \"%s\" is "
			                             "in the process of being detached",
			                             info.name, info.path);
		}
		return nullptr;
	}
	VerifyReattachOptions(*database, info, options);
	database->SetAccessMode(options.access_mode);
	database->SetForeignServer(options.foreign_server);
	auto attached_db = FinalizeAttach(context, info, database, info.name);
	if (attached_db != database) {
		// IF NOT EXISTS, and another attach claimed the name while we got here: it wins, and the file
		// stays with the database that already had it open
		return attached_db;
	}
	claim.Commit(info.name);
	if (!options.default_table.Name().empty()) {
		database->GetCatalog().SetDefaultTable(options.default_table.Schema(), options.default_table.Name());
	}
	return attached_db;
}

shared_ptr<AttachedDatabase> DatabaseManager::FinalizeAttach(ClientContext &context, AttachInfo &info,
                                                             shared_ptr<AttachedDatabase> attached_db,
                                                             const Identifier &name) {
	shared_ptr<AttachedDatabase> detached_db;
	{
		lock_guard<mutex> guard(databases_lock);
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
				throw BinderException("Failed to attach database: database with name %s already exists", name);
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
		throw BinderException("Cannot detach database %s because it is the default database. Select a different "
		                      "database using `USE` to allow detaching this database",
		                      name);
	}

	auto attached_db = DetachInternal(name);
	if (!attached_db) {
		if (if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
			throw BinderException("Failed to detach database with name %s: database not found", name);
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

void DatabaseManager::AddPendingTeardown(unique_ptr<ResourceDeleter> deleter) {
	lock_guard<mutex> guard(pending_teardowns_lock);
	pending_teardowns.push_back(std::move(deleter));
}

void DatabaseManager::DrainPendingTeardowns() {
	vector<unique_ptr<ResourceDeleter>> to_run;
	{
		lock_guard<mutex> guard(pending_teardowns_lock);
		to_run = std::move(pending_teardowns);
		pending_teardowns.clear();
	}
	// Best-effort: the statement that owned these resources is gone, so a failure can only be logged.
	for (auto &deleter : to_run) {
		deleter->TryDelete();
	}
}

void DatabaseManager::DetachResourceBorrowers(ClientContext &context, const string &resource_name) {
	vector<Identifier> to_detach;
	{
		lock_guard<mutex> guard(databases_lock);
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
		throw InternalException("Unsupported ALTER DATABASE operation");
	}
}

void DatabaseManager::RenameDatabase(ClientContext &context, const Identifier &old_name, const Identifier &new_name,
                                     OnEntryNotFound if_not_found) {
	if (IsReservedName(new_name)) {
		throw BinderException("Database name %s cannot be used because it is a reserved name", new_name);
	}
	if (GetDefaultDatabase(context) == old_name) {
		// Renaming the connected database (e.g. the serenedb facade catalog) would
		// leave every session routing to a name that no longer exists. Match PG.
		throw BinderException("current database cannot be renamed");
	}

	shared_ptr<AttachedDatabase> attached_db;
	{
		lock_guard<mutex> guard(databases_lock);
		auto old_entry = databases.find(old_name);
		if (old_entry == databases.end()) {
			if (if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
				throw BinderException("Failed to rename database %s: database not found", old_name);
			}
			return;
		}

		auto new_entry = databases.find(new_name);
		if (new_entry != databases.end()) {
			throw BinderException("Failed to rename database %s to %s: database with new name already exists", old_name,
			                      new_name);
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

shared_ptr<AttachedDatabase> DatabaseManager::DetachInternal(const Identifier &name) {
	shared_ptr<AttachedDatabase> attached_db;
	{
		lock_guard<mutex> guard(databases_lock);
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
	shared_ptr<AttachedDatabase> reverted;
	if (!replaced) {
		reverted = DetachInternal(db.GetName());
	} else {
		{
			lock_guard<mutex> guard(databases_lock);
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
	return path_manager->ApproxDatabaseCount();
}

InsertDatabasePathResult DatabaseManager::InsertDatabasePath(const AttachInfo &info, AttachOptions &options) {
	return path_manager->InsertDatabasePath(*this, info.path, info.name, info.on_conflict, options);
}

vector<string> DatabaseManager::GetAttachedDatabasePaths() {
	vector<string> result;
	lock_guard<mutex> guard(databases_lock);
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
	if (StringUtil::CIEquals(options.db_type, "duckdb")) {
		options.db_type = "";
		return;
	}

	// Try to extract the database type from the path.
	if (options.db_type.empty()) {
		auto &fs = FileSystem::GetFileSystem(context);
		// Prefetch the header for a DuckDB file, reused when opening it (see AttachOptions::prefetched).
		DBPathAndType::CheckMagicBytes(context, fs, info.path, options.db_type, &options.prefetched);
	}

	if (options.db_type.empty()) {
		return;
	}

	auto storage_extension_name = ExtensionHelper::ApplyExtensionAlias(options.db_type);
	if (StorageExtension::Find(config, storage_extension_name)) {
		// If the database type is already registered, we don't need to load it again.
		return;
	}
	auto extension_name =
	    ExtensionHelper::FindExtensionInEntries(Identifier(storage_extension_name), EXTENSION_STORAGE_EXTENSIONS);
	if (extension_name.empty()) {
		//! Couldn't find a mapping, assume that the storage extension name is also the extension name
		extension_name = storage_extension_name;
	}

	// If we are loading a database type from an extension, then we need to check if that extension is loaded.
	if (!Catalog::TryAutoLoad(context, extension_name)) {
		// FIXME: Here it might be preferable to use an AutoLoadOrThrow kind of function
		// so that either there will be success or a message to throw, and load will be
		// attempted only once respecting the auto-loading options
		ExtensionHelper::LoadExternalExtension(context, {extension_name});
	}
}

Identifier DatabaseManager::GetDefaultDatabase(ClientContext &context) {
	auto result = TryGetDefaultDatabase(context);
	if (!IsInvalidCatalog(result)) {
		return result;
	}
	auto &connected_with = ClientData::Get(context).default_database;
	if (!IsInvalidCatalog(connected_with)) {
		throw CatalogException("The default database %s has been detached: select another database using `USE`",
		                       connected_with);
	}
	// Reachable on an instance created without a database (DuckDB::CreateEmpty).
	throw CatalogException("No database is attached: attach one with ATTACH before referring to a database");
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
	lock_guard<mutex> guard(databases_lock);
	return default_database;
}

void DatabaseManager::SetDefaultDatabase(const Identifier &name) {
	lock_guard<mutex> guard(databases_lock);
	if (!IsInvalidCatalog(name) && databases.find(name) == databases.end()) {
		throw BinderException("Cannot make database %s the default database: it is not attached", name);
	}
	default_database = name;
}

vector<shared_ptr<AttachedDatabase>> DatabaseManager::GetDatabases(ClientContext &context,
                                                                   const optional_idx max_db_count) {
	vector<shared_ptr<AttachedDatabase>> result;

	lock_guard<mutex> guard(databases_lock);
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

vector<shared_ptr<AttachedDatabase>> DatabaseManager::GetDatabases() {
	vector<shared_ptr<AttachedDatabase>> result;

	lock_guard<mutex> guard(databases_lock);
	for (auto &entry : databases) {
		result.push_back(entry.second);
	}
	result.push_back(system);
	return result;
}

void DatabaseManager::ResetDatabases() {
	auto shared_db_pointers = GetDatabases();
	for (auto &entry : shared_db_pointers) {
		entry->Close(DatabaseCloseAction::TRY_CHECKPOINT);
		entry.reset();
	}
}

Catalog &DatabaseManager::GetSystemCatalog() {
	D_ASSERT(system);
	return system->GetCatalog();
}

} // namespace duckdb
