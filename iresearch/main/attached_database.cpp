#include "iresearch/main/attached_database.hpp"

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/constants.hpp"
#include "iresearch/common/fault_points.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/main/external_resources_manager.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parser/parsed_data/attach_info.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/storage/storage_extension.hpp"
#include "iresearch/main/valid_checker.hpp"
#include "iresearch/transaction/transaction_manager.hpp"
#include "iresearch/catalog/catalog.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_split.h>

namespace duckdb {

//===--------------------------------------------------------------------===//
// Attach Options
//===--------------------------------------------------------------------===//

//! The spellings of the access mode option, and whether `true` means read-only for each.
static const case_insensitive_map_view_t<bool> ACCESS_MODE_OPTIONS = {
    {"readonly", true}, {"read_only", true}, {"readwrite", false}, {"read_write", false}};

std::string AttachOptions::OptionSetting(std::string_view name) {
	if (ACCESS_MODE_OPTIONS.contains(name)) {
		return "access_mode";
	}
	return absl::AsciiStrToLower(name);
}

AttachOptions::AttachOptions(const irs::containers::NodeHashMap<std::string, Value> &attach_options, const AccessMode default_access_mode)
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
			db_type = absl::AsciiStrToLower(StringValue::Get(entry.second.DefaultCastAs(LogicalType::VARCHAR)));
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
      close_lock(std::make_shared<absl::Mutex>()) {
	D_ASSERT(type == AttachedDatabaseType::TEMP_DATABASE || type == AttachedDatabaseType::SYSTEM_DATABASE);
	internal = true;
	auto &create_internal_catalog = DBConfig::GetConfig(db).create_internal_catalog;
	if (!create_internal_catalog) {
		return;
	}
	if (type == AttachedDatabaseType::SYSTEM_DATABASE) {
		visibility = AttachVisibility::HIDDEN;
	}
	auto internal_catalog = create_internal_catalog(*this);
	catalog = std::move(internal_catalog.catalog);
	transaction_manager = std::move(internal_catalog.transaction_manager);
}

AttachedDatabase::AttachedDatabase(DatabaseInstance &db, Catalog &catalog_p, Identifier name_p, AttachOptions &options)
    : CatalogEntry(CatalogType::DATABASE_ENTRY, std::move(name_p), DatabaseManager::Get(db).NextOid()), db(db),
      validity(db, ValidChecker::Scope::DATABASE), opened_read_only(options.access_mode == AccessMode::READ_ONLY),
      parent_catalog(&catalog_p), close_lock(std::make_shared<absl::Mutex>()) {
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
      parent_catalog(&catalog_p), storage_extension(&storage_extension_p), close_lock(std::make_shared<absl::Mutex>()) {
	SetAccessMode(options.access_mode);
	visibility = options.visibility;
	owner = options.owner;
	foreign_server = options.foreign_server;
	ephemeral = options.ephemeral;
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
	return type.load(std::memory_order_relaxed) == AttachedDatabaseType::SYSTEM_DATABASE;
}

bool AttachedDatabase::IsTemporary() const {
	return type.load(std::memory_order_relaxed) == AttachedDatabaseType::TEMP_DATABASE;
}
bool AttachedDatabase::IsReadOnly() const {
	return type.load(std::memory_order_relaxed) == AttachedDatabaseType::READ_ONLY_DATABASE;
}

static std::string RemoveQueryParams(std::string_view name) {
	auto parts = absl::StrSplit(name, "?", absl::SkipEmpty());
	auto first = parts.begin();
	return std::string(first == parts.end() ? name : *first);
}

Identifier AttachedDatabase::ExtractDatabaseName(DatabaseInstance &db, const std::string &dbpath) {
	if (dbpath.empty() || dbpath == IN_MEMORY_PATH) {
		return Identifier("memory");
	}
	auto name = RemoveQueryParams(FileSystem::GetFileSystem(db).ExtractBaseName(dbpath));
	if (DatabaseManager::Get(db).IsReservedName(Identifier(name))) {
		name += "_db";
	}
	return Identifier(name);
}

static bool IsLastReference(const std::shared_ptr<AttachedDatabase> &attached_db) {
	if (attached_db.use_count() != 1) {
		return false;
	}
	std::shared_ptr<AttachedDatabase>(attached_db).reset();
	return true;
}

void AttachedDatabase::InvokeCloseIfLastReference(std::shared_ptr<AttachedDatabase> &attached_db, ClientContext &context) {
	auto owner = attached_db->shared_from_this();
	attached_db.reset();
	bool last = false;
	{
		absl::MutexLock guard(*owner->close_lock);
		last = IsLastReference(owner);
		if (last) {
			owner->is_closing = true;
		}
	}
	if (!last) {
		return;
	}
	SDB_PARK_ONCE_ON_FAILURE("attached_database_close");
	owner->Close();
}

std::shared_ptr<AttachedDatabase> AttachedDatabase::TryGetReference(const std::weak_ptr<AttachedDatabase> &attached_db) {
	auto database = attached_db.lock();
	if (!database || !database->Pin()) {
		return nullptr;
	}
	auto &pinned = *database;
	return std::shared_ptr<AttachedDatabase>(&pinned, [database = std::move(database)](AttachedDatabase *pinned) mutable {
		pinned->Unpin();
		database.reset();
	});
}

bool AttachedDatabase::Pin() {
	absl::MutexLock guard(*close_lock);
	if (is_closing) {
		return false;
	}
	++pins;
	return true;
}

void AttachedDatabase::Unpin() {
	absl::MutexLock guard(*close_lock);
	--pins;
}

void AttachedDatabase::Initialize(optional_ptr<ClientContext> context) {
	if (catalog) {
		catalog->Initialize(context, IsSystem());
	}
}

void AttachedDatabase::FinalizeLoad(optional_ptr<ClientContext> context) {
	if (catalog) {
		catalog->FinalizeLoad(context);
	}
}

static void ThrowNoCatalog() {
	throw CatalogException("this instance has no catalog: it runs no SQL");
}

Catalog &AttachedDatabase::GetCatalog() {
	if (!catalog) {
		ThrowNoCatalog();
	}
	return *catalog;
}

TransactionManager &AttachedDatabase::GetTransactionManager() {
	if (!transaction_manager) {
		ThrowNoCatalog();
	}
	return *transaction_manager;
}

Catalog &AttachedDatabase::ParentCatalog() {
	return *parent_catalog;
}

const Catalog &AttachedDatabase::ParentCatalog() const {
	return *parent_catalog;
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

std::unique_ptr<ResourceDeleter> AttachedDatabase::ExtractDeleter() {
	if (deleter_function.empty()) {
		return nullptr;
	}
	auto result = std::make_unique<ResourceDeleter>(db, std::move(deleter_function), std::move(deleter_payload),
	                                         std::move(deleter_resource_type), std::move(deleter_resource_name));
	deleter_function.clear();
	return result;
}

void AttachedDatabase::Close() {
	std::optional<TaskScheduler::BlockingScope> blocking;
	{
		absl::MutexLock guard(*close_lock);
		is_closing = true;
		if (pins != 0) {
			blocking.emplace();
			const auto unpinned = [&] {
				return pins == 0;
			};
			close_lock->Await(absl::Condition(&unpinned));
		}
		if (is_closed) {
			return;
		}
		is_closed = true;
	}
	blocking.reset();
	Cleanup();
}

void AttachedDatabase::Cleanup() {
	transaction_manager.reset();
	catalog.reset();
}

} // namespace duckdb
