#include "iresearch/main/attached_database.hpp"

#include "iresearch/catalog/duck_catalog.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/constants.hpp"
#include "iresearch/common/fault_points.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/main/external_resources_manager.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/parsed_data/attach_info.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/storage/storage_extension.hpp"
#include "iresearch/storage/storage_manager.hpp"
#include "iresearch/transaction/duck_transaction_manager.hpp"
#include "iresearch/main/database_path_and_type.hpp"
#include "iresearch/main/valid_checker.hpp"
#include "iresearch/storage/block_allocator.hpp"
#include "iresearch/storage/block_manager.hpp"
#include "iresearch/storage/metadata/metadata_manager.hpp"
#include "iresearch/main/settings.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Attach Options
//===--------------------------------------------------------------------===//
AttachOptions::AttachOptions(const DBConfigOptions &options)
    : access_mode(options.access_mode), db_type(options.database_type) {
}

//! The spellings of the access mode option, and whether `true` means read-only for each.
static const case_insensitive_map_view_t<bool> ACCESS_MODE_OPTIONS = {
    {"readonly", true}, {"read_only", true}, {"readwrite", false}, {"read_write", false}};

string AttachOptions::OptionSetting(std::string_view name) {
	if (ACCESS_MODE_OPTIONS.contains(name)) {
		return "access_mode";
	}
	return StringUtil::Lower(name);
}

AttachOptions::AttachOptions(const unordered_map<string, Value> &attach_options, const AccessMode default_access_mode)
    : access_mode(default_access_mode) {
	for (auto &entry : attach_options) {
		auto access_mode_option = ACCESS_MODE_OPTIONS.find(entry.first);
		if (access_mode_option != ACCESS_MODE_OPTIONS.end()) {
			// Extract the access mode; the option reads inverted for the readwrite spellings.
			auto value = BooleanValue::Get(entry.second.DefaultCastAs(LogicalType::BOOLEAN));
			access_mode = value == access_mode_option->second ? AccessMode::READ_ONLY : AccessMode::READ_WRITE;
			continue;
		}

		if (entry.first == "type") {
			// Extract the database type. Normalize case so that
			// `TYPE sqlite` and `TYPE 'SQLite'` are equivalent.
			// `TYPE sqlite` and `TYPE 'sqlite3'` are NOT equivalent, aliasing to be applied on comparison
			db_type = StringUtil::Lower(StringValue::Get(entry.second.DefaultCastAs(LogicalType::VARCHAR)));
			continue;
		}

		if (entry.first == "default_table") {
			default_table = QualifiedName::Parse(StringValue::Get(entry.second.DefaultCastAs(LogicalType::VARCHAR)));
			continue;
		}

		if (entry.first == "hidden") {
			auto is_hidden = BooleanValue::Get(entry.second.DefaultCastAs(LogicalType::BOOLEAN));
			if (is_hidden) {
				visibility = AttachVisibility::HIDDEN;
			}
			continue;
		}

		if (entry.first == "vacuum_rebuild_indexes") {
			const auto threshold = UBigIntValue::Get(entry.second.DefaultCastAs(LogicalType::UBIGINT));
			try {
				vacuum_rebuild_indexes_threshold = threshold;
			} catch (InternalException &e) {
				throw InvalidInputException("Invalid setting for vacuum_rebuild_indexes: %d (valid range is 0 - %d)",
				                            threshold,
				                            UBigIntValue::Get(Value::MaximumValue(LogicalType::UBIGINT)) - 1);
			}
			continue;
		}
		options.emplace(entry.first, entry.second);
	}
}

//===--------------------------------------------------------------------===//
// Attached Database
//===--------------------------------------------------------------------===//
ValidChecker &ValidChecker::Get(AttachedDatabase &db) {
	return db.GetValidChecker();
}

AttachedDatabase::AttachedDatabase(DatabaseInstance &db, AttachedDatabaseType type)
    : CatalogEntry(CatalogType::DATABASE_ENTRY,
                   Identifier(type == AttachedDatabaseType::SYSTEM_DATABASE ? SYSTEM_CATALOG : TEMP_CATALOG), 0),
      db(db), validity(db, ValidChecker::Scope::DATABASE), type(type), opened_read_only(false),
      close_lock(make_shared_ptr<mutex>()) {
	// This database does not have storage, or uses temporary_objects for in-memory storage.
	D_ASSERT(type == AttachedDatabaseType::TEMP_DATABASE || type == AttachedDatabaseType::SYSTEM_DATABASE);
	internal = true;
	if (auto &create_internal_catalog = DBConfig::GetConfig(db).create_internal_catalog) {
		if (type == AttachedDatabaseType::SYSTEM_DATABASE) {
			visibility = AttachVisibility::HIDDEN;
		}
		auto internal_catalog = create_internal_catalog(*this);
		catalog = std::move(internal_catalog.catalog);
		transaction_manager = std::move(internal_catalog.transaction_manager);
		return;
	}
	if (type == AttachedDatabaseType::TEMP_DATABASE) {
		unordered_map<string, Value> options;
		AttachOptions attach_options(options, AccessMode::READ_WRITE);
		storage = make_uniq<StorageManager>(*this, string(IN_MEMORY_PATH), attach_options);
	}

	catalog = make_uniq<DuckCatalog>(*this);
	transaction_manager = make_uniq<DuckTransactionManager>(*this);
}

AttachedDatabase::AttachedDatabase(DatabaseInstance &db, Catalog &catalog_p, Identifier name_p, string file_path_p,
                                   AttachOptions &options)
    : CatalogEntry(CatalogType::DATABASE_ENTRY, std::move(name_p), DatabaseManager::Get(db).NextOid()), db(db),
      validity(db, ValidChecker::Scope::DATABASE), opened_read_only(options.access_mode == AccessMode::READ_ONLY),
      parent_catalog(&catalog_p), close_lock(make_shared_ptr<mutex>()) {
	SetAccessMode(options.access_mode);
	visibility = options.visibility;
	owner = options.owner;
	foreign_server = options.foreign_server;
	ephemeral = options.ephemeral;
	vacuum_rebuild_threshold = options.vacuum_rebuild_indexes_threshold;
	original_path = options.original_path;
	deleter_function = options.deleter_function;
	deleter_payload = options.deleter_payload;
	deleter_resource_type = options.deleter_resource_type;
	deleter_resource_name = options.deleter_resource_name;
	borrowed_resource_name = options.borrowed_resource_name;

	// We create the storage after the catalog to guarantee we allow extensions to instantiate the DuckCatalog.
	catalog = make_uniq<DuckCatalog>(*this);
	storage = make_uniq<StorageManager>(*this, std::move(file_path_p), options);
	transaction_manager = make_uniq<DuckTransactionManager>(*this);
	attach_options = options.options;
	internal = true;
}

AttachedDatabase::AttachedDatabase(DatabaseInstance &db, Catalog &catalog_p, Identifier name_p, AttachOptions &options)
    : CatalogEntry(CatalogType::DATABASE_ENTRY, std::move(name_p), DatabaseManager::Get(db).NextOid()), db(db),
      validity(db, ValidChecker::Scope::DATABASE), opened_read_only(options.access_mode == AccessMode::READ_ONLY),
      parent_catalog(&catalog_p), close_lock(make_shared_ptr<mutex>()) {
	SetAccessMode(options.access_mode);
	visibility = options.visibility;
	owner = options.owner;
	foreign_server = options.foreign_server;
	auto internal_catalog = options.create_catalog(*this);
	catalog = std::move(internal_catalog.catalog);
	transaction_manager = std::move(internal_catalog.transaction_manager);
	attach_options = options.options;
	internal = true;
}

AttachedDatabase::AttachedDatabase(DatabaseInstance &db, Catalog &catalog_p, StorageExtension &storage_extension_p,
                                   ClientContext &context, Identifier name_p, AttachInfo &info, AttachOptions &options)
    : CatalogEntry(CatalogType::DATABASE_ENTRY, std::move(name_p), DatabaseManager::Get(db).NextOid()), db(db),
      validity(db, ValidChecker::Scope::DATABASE), opened_read_only(options.access_mode == AccessMode::READ_ONLY),
      parent_catalog(&catalog_p), storage_extension(&storage_extension_p), close_lock(make_shared_ptr<mutex>()) {
	SetAccessMode(options.access_mode);
	visibility = options.visibility;
	owner = options.owner;
	foreign_server = options.foreign_server;
	ephemeral = options.ephemeral;
	vacuum_rebuild_threshold = options.vacuum_rebuild_indexes_threshold;
	original_path = options.original_path;
	deleter_function = options.deleter_function;
	deleter_payload = options.deleter_payload;
	deleter_resource_type = options.deleter_resource_type;
	deleter_resource_name = options.deleter_resource_name;
	borrowed_resource_name = options.borrowed_resource_name;

	optional_ptr<StorageExtensionInfo> storage_info = storage_extension->storage_info.get();
	catalog = storage_extension->attach(storage_info, context, *this, name.GetIdentifierName(), info, options);
	if (!catalog) {
		throw InternalException("AttachedDatabase - attach function did not return a catalog");
	}
	if (catalog->IsDuckCatalog()) {
		// The attached database uses the DuckCatalog.
		storage = make_uniq<StorageManager>(*this, info.path, options);
	}
	transaction_manager = storage_extension->create_transaction_manager(storage_info, *this, *catalog);
	if (!transaction_manager) {
		throw InternalException(
		    "AttachedDatabase - create_transaction_manager function did not return a transaction manager");
	}
	attach_options = options.options;
	internal = true;
}

AttachedDatabase::~AttachedDatabase() {
	Close();
}

bool AttachedDatabase::IsSystem() const {
	D_ASSERT(!storage || type.load(std::memory_order_relaxed) != AttachedDatabaseType::SYSTEM_DATABASE);
	return type.load(std::memory_order_relaxed) == AttachedDatabaseType::SYSTEM_DATABASE;
}

bool AttachedDatabase::IsTemporary() const {
	return type.load(std::memory_order_relaxed) == AttachedDatabaseType::TEMP_DATABASE;
}
bool AttachedDatabase::IsReadOnly() const {
	return type.load(std::memory_order_relaxed) == AttachedDatabaseType::READ_ONLY_DATABASE;
}

bool AttachedDatabase::NameIsReserved(const Identifier &name) {
	return name == DEFAULT_SCHEMA || name == TEMP_CATALOG || name == SYSTEM_CATALOG;
}

idx_t AttachedDatabase::GetVacuumRebuildIndexThreshold() const {
	if (vacuum_rebuild_threshold.IsValid()) {
		return vacuum_rebuild_threshold.GetIndex();
	}
	return Settings::Get<VacuumRebuildIndexesSetting>(db);
}

static string RemoveQueryParams(const string &name) {
	auto vec = StringUtil::Split(name, "?");
	D_ASSERT(!vec.empty());
	return vec[0];
}

Identifier AttachedDatabase::ExtractDatabaseName(DatabaseInstance &db, const string &dbpath) {
	if (dbpath.empty() || dbpath == IN_MEMORY_PATH) {
		return Identifier("memory");
	}
	auto name = RemoveQueryParams(FileSystem::GetFileSystem(db).ExtractBaseName(dbpath));
	if (DatabaseManager::Get(db).IsReservedName(Identifier(name))) {
		name += "_db";
	}
	return Identifier(name);
}

static bool IsLastReference(const shared_ptr<AttachedDatabase> &attached_db) {
	if (attached_db.use_count() != 1) {
		return false;
	}
	shared_ptr<AttachedDatabase>(attached_db).reset();
	return true;
}

void AttachedDatabase::InvokeCloseIfLastReference(shared_ptr<AttachedDatabase> &attached_db, ClientContext &context) {
	auto close_lock = attached_db->close_lock;
	{
		lock_guard<mutex> guard(*close_lock);
		if (!IsLastReference(attached_db)) {
			attached_db.reset();
			return;
		}
		attached_db->is_closing = true;
	}
	SDB_PARK_ONCE_ON_FAILURE("attached_database_close");
	attached_db->Close();
	attached_db.reset();
}

shared_ptr<AttachedDatabase> AttachedDatabase::TryGetReference(const weak_ptr<AttachedDatabase> &attached_db) {
	auto result = attached_db.lock();
	if (!result) {
		return nullptr;
	}
	auto close_lock = result->close_lock;
	lock_guard<mutex> guard(*close_lock);
	if (result->is_closing) {
		result.reset();
	}
	return result;
}

void AttachedDatabase::Initialize(optional_ptr<ClientContext> context) {
	if (IsSystem()) {
		catalog->Initialize(context, true);
	} else {
		catalog->Initialize(context, false);
	}
	if (storage) {
		storage->Initialize(context);
	}
}

void AttachedDatabase::FinalizeLoad(optional_ptr<ClientContext> context) {
	catalog->FinalizeLoad(context);
}

bool AttachedDatabase::HasStorageManager() const {
	return storage.get();
}

StorageManager &AttachedDatabase::GetStorageManager() {
	if (!storage) {
		throw InternalException("Internal system catalog does not have storage");
	}
	return *storage;
}

const StorageManager &AttachedDatabase::GetStorageManager() const {
	if (!storage) {
		throw InternalException("Internal system catalog does not have storage");
	}
	return *storage;
}

Catalog &AttachedDatabase::GetCatalog() {
	return *catalog;
}

TransactionManager &AttachedDatabase::GetTransactionManager() {
	return *transaction_manager;
}

Catalog &AttachedDatabase::ParentCatalog() {
	return *parent_catalog;
}

const Catalog &AttachedDatabase::ParentCatalog() const {
	return *parent_catalog;
}

bool AttachedDatabase::IsInitialDatabase() const {
	return is_initial_database;
}

void AttachedDatabase::Invalidate(const string &reason) {
	ValidChecker::Invalidate(*this, StringUtil::Format("Database %s has been invalidated because checkpointing "
	                                                   "failed. It is an in-memory database, so its data cannot be "
	                                                   "recovered. Original error: %s",
	                                                   GetName(), reason));
}

void AttachedDatabase::SetInitialDatabase() {
	is_initial_database = true;
}

void AttachedDatabase::SetAccessMode(AccessMode access_mode) {
	type.store(access_mode == AccessMode::READ_ONLY ? AttachedDatabaseType::READ_ONLY_DATABASE
	                                                : AttachedDatabaseType::READ_WRITE_DATABASE,
	           std::memory_order_relaxed);
}

void AttachedDatabase::OnDetach(ClientContext &context) {
	if (catalog) {
		catalog->OnDetach(context);
	}
}

unique_ptr<ResourceDeleter> AttachedDatabase::ExtractDeleter() {
	if (deleter_function.empty()) {
		return nullptr;
	}
	auto result = make_uniq<ResourceDeleter>(db, std::move(deleter_function), std::move(deleter_payload),
	                                         std::move(deleter_resource_type), std::move(deleter_resource_name));
	deleter_function.clear();
	return result;
}

void AttachedDatabase::Close() {
	if (is_closed) {
		return;
	}
	D_ASSERT(catalog);
	is_closed = true;
	Cleanup();
}

void AttachedDatabase::Cleanup() {
	transaction_manager.reset();
	catalog.reset();
	storage.reset();
}

} // namespace duckdb
