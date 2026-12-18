//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/attached_database.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/synchronization/mutex.h>
#include <optional>
#include "iresearch/main/config.hpp"
#include "iresearch/catalog/catalog_entry.hpp"
#include "iresearch/common/atomic.hpp"
#include "iresearch/main/valid_checker.hpp"
#include "iresearch/utils/lazy.hpp"

namespace duckdb {
class Catalog;
struct CSVRejectsTables;
class DatabaseInstance;
class DatabasePin;
class TransactionManager;
class StorageExtension;
struct StorageExtensionInfo;
class DatabaseManager;
class ResourceDeleter;

struct AttachInfo;

enum class AttachedDatabaseType {
	READ_WRITE_DATABASE,
	READ_ONLY_DATABASE,
	SYSTEM_DATABASE,
	TEMP_DATABASE,
};

enum class AttachVisibility { SHOWN, HIDDEN };

//! AttachOptions holds information about a database we plan to attach. These options are generalized, i.e.,
//! they have to apply to any database type.
struct AttachOptions {
	//! Constructor for databases we attach when using ATTACH DATABASE.
	AttachOptions(const irs::containers::NodeHashMap<std::string, Value> &options, const AccessMode default_access_mode);

	//! The setting an attach option controls, lower-cased. All four spellings of the access mode
	//! (readonly, read_only, readwrite, read_write) share one setting, so two of them in the same
	//! statement are a collision rather than two independent options.
	static std::string OptionSetting(std::string_view name);

	//! Defaults to the access mode configured in the DBConfig, unless specified otherwise.
	AccessMode access_mode;
	//! The database type. Empty means an in-memory DuckDB database.
	std::string db_type;
	std::function<InternalCatalog(AttachedDatabase &)> create_catalog;
	//! The verbatim path before extension-prefix stripping. Unset if not from an ATTACH statement.
	std::optional<std::string> original_path;
	//! Set of remaining (key, value) options
	irs::containers::NodeHashMap<std::string, Value> options;
	//! (optionally) a catalog can be provided with a default table
	QualifiedName default_table;
	//! Whether this is the main database.
	bool is_main_database = false;
	//! The visibility of the attached database
	AttachVisibility visibility = AttachVisibility::SHOWN;
	//! Whether this attachment is ephemeral: created implicitly by `CONNECT '<uri>'` and detached
	//! again on DISCONNECT. Not settable via SQL; only the connection-string CONNECT path sets it.
	bool ephemeral = false;
	optional_idx owner;
	optional_idx foreign_server;
	//! Deleter binding (from ATTACH/CONNECT TO EXTERNAL RESOURCE): on detach, `<deleter_function>(<deleter_payload>)`
	//! runs to tear down the external resource the attachment owns.
	std::string deleter_function;
	Value deleter_payload;
	//! Type and name of the owned resource, for teardown logging only. The name is the database alias,
	//! or empty where there is none (CONNECT).
	std::string deleter_resource_type;
	std::string deleter_resource_name;
	//! Registered resource this attachment BORROWS (from `ATTACH/CONNECT TO EXTERNAL RESOURCE <name>`): it binds
	//! no deleter and does not block DESTROY, it only lets DESTROY report what it invalidated. Empty if none.
	std::string borrowed_resource_name;
};

//! The AttachedDatabase represents an attached database instance.
class AttachedDatabase : public CatalogEntry, public std::enable_shared_from_this<AttachedDatabase> {
public:
	//! Create the built-in system database (without storage).
	explicit AttachedDatabase(DatabaseInstance &db, AttachedDatabaseType type = AttachedDatabaseType::SYSTEM_DATABASE);
	AttachedDatabase(DatabaseInstance &db, Catalog &catalog, Identifier name, AttachOptions &options);
	//! Create an attached database instance with the specified storage extension.
	AttachedDatabase(DatabaseInstance &db, Catalog &catalog, StorageExtension &ext, ClientContext &context,
	                 Identifier name, AttachInfo &info, AttachOptions &options);
	~AttachedDatabase() override;

	//! Initializes the catalog and storage of the attached database.
	void Initialize(optional_ptr<ClientContext> context = nullptr);
	void FinalizeLoad(optional_ptr<ClientContext> context);
	//! Close the database before shutting it down.
	void Close();

	Catalog &ParentCatalog() override;
	const Catalog &ParentCatalog() const override;
	Catalog &GetCatalog();
	CSVRejectsTables &GetCSVRejectsTables();
	TransactionManager &GetTransactionManager();
	DatabaseInstance &GetDatabase() {
		return db;
	}
	ValidChecker &GetValidChecker() {
		return validity;
	}

	optional_ptr<StorageExtension> GetStorageExtension() {
		return storage_extension;
	}

	const Identifier &GetName() const {
		return name;
	}
	void SetName(const Identifier &new_name) {
		name = new_name;
	}
	//! Move the deleter binding out, if any. Call once the attachment is out of the databases map and
	//! held exclusively, and run the deleter only with no lock held -- it executes SQL.
	std::unique_ptr<ResourceDeleter> ExtractDeleter();
	void SetReplaced(std::shared_ptr<AttachedDatabase> database) {
		replaced = std::move(database);
	}
	std::shared_ptr<AttachedDatabase> TakeReplaced() {
		return std::move(replaced);
	}
	bool IsSystem() const;
	bool IsTemporary() const;
	bool IsReadOnly() const;
	bool OpenedReadOnly() const {
		return opened_read_only;
	}
	void SetInitialDatabase();
	void SetAccessMode(AccessMode access_mode);
	void OnDetach(ClientContext &context);
	AttachVisibility GetVisibility() const {
		return visibility;
	}
	optional_idx Owner() const {
		return owner;
	}
	optional_idx ForeignServer() const {
		return foreign_server;
	}
	void SetForeignServer(optional_idx server) {
		foreign_server = server;
	}
	//! True for attachments created implicitly by `CONNECT '<uri>'`; DISCONNECT detaches them.
	bool IsEphemeral() const {
		return ephemeral;
	}
	//! The registered external resource this attachment borrows, or empty if it borrows none.
	const std::string &GetBorrowedResourceName() const {
		return borrowed_resource_name;
	}
	const irs::containers::NodeHashMap<std::string, Value> &GetAttachOptions() const {
		return attach_options;
	}
	//! The verbatim ATTACH path before extension-prefix stripping. Unset if not from an ATTACH statement.
	const std::optional<std::string> &GetOriginalPath() const {
		return original_path;
	}
	static Identifier ExtractDatabaseName(DatabaseInstance &db, const std::string &dbpath);
	static DatabasePin TryPin(const std::weak_ptr<AttachedDatabase> &attached_database);

private:
	friend class DatabasePin;

	DatabaseInstance &db;
	ValidChecker validity;
	std::unique_ptr<Catalog> catalog;
	std::unique_ptr<TransactionManager> transaction_manager;
	std::atomic<AttachedDatabaseType> type;
	const bool opened_read_only;
	optional_ptr<Catalog> parent_catalog;
	optional_ptr<StorageExtension> storage_extension;
	AttachVisibility visibility = AttachVisibility::SHOWN;
	optional_idx owner;
	optional_idx foreign_server;
	bool ephemeral = false;
	bool is_initial_database = false;
	absl::Mutex pin_lock;
	idx_t pins ABSL_GUARDED_BY(pin_lock) = 0;
	bool closing ABSL_GUARDED_BY(pin_lock) = false;
	irs::containers::NodeHashMap<std::string, Value> attach_options;
	std::optional<std::string> original_path;
	//! Deleter binding (from ATTACH/CONNECT TO EXTERNAL RESOURCE): moved out via ExtractDeleter on detach.
	std::string deleter_function;
	Value deleter_payload;
	std::string deleter_resource_type;
	std::string deleter_resource_name;
	//! Registered resource this attachment borrows without owning; see AttachOptions.
	std::string borrowed_resource_name;
	std::shared_ptr<AttachedDatabase> replaced;
	irs::Lazy<std::unique_ptr<CSVRejectsTables>> csv_rejects;

private:
	//! Clean any (shared) resources held by the database.
	void Cleanup();
	void Unpin();
	bool Unpinned() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(pin_lock) {
		return pins == 0;
	}
};

class DatabasePin {
public:
	DatabasePin() = default;
	DatabasePin(const DatabasePin &) = delete;
	DatabasePin &operator=(const DatabasePin &) = delete;
	DatabasePin(DatabasePin &&other) noexcept = default;
	DatabasePin &operator=(DatabasePin &&other) noexcept;
	~DatabasePin();

	explicit operator bool() const noexcept {
		return database != nullptr;
	}
	AttachedDatabase &operator*() const noexcept {
		return *database;
	}
	AttachedDatabase *operator->() const noexcept {
		return database.get();
	}

private:
	friend class AttachedDatabase;
	explicit DatabasePin(std::shared_ptr<AttachedDatabase> database_p) noexcept : database(std::move(database_p)) {
	}
	void Reset() noexcept;

	std::shared_ptr<AttachedDatabase> database;
};

} // namespace duckdb
