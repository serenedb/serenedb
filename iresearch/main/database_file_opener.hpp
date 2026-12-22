//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/database_file_opener.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/file_opener.hpp"
#include "iresearch/common/local_file_system.hpp"
#include "iresearch/common/opener_file_system.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/logging/log_manager.hpp"

namespace duckdb {
class DatabaseInstance;

class DatabaseFileOpener : public FileOpener {
public:
	explicit DatabaseFileOpener(DatabaseInstance &db_p) : db(db_p) {
	}

	std::shared_ptr<Logger> GetLogger(std::string_view log_type, LogLevel level) const override {
		return db.GetLogManager().GlobalLoggerFor(log_type, level);
	}

	SettingLookupResult TryGetCurrentSetting(const Identifier &key, Value &result) override {
		return db.TryGetCurrentSetting(key, result);
	}

	SettingLookupResult TryGetCurrentSetting(const Identifier &key, Value &result, FileOpenerInfo &) override {
		return db.TryGetCurrentSetting(key, result);
	}

	optional_ptr<ClientContext> TryGetClientContext() override {
		return nullptr;
	}

	optional_ptr<DatabaseInstance> TryGetDatabase() override {
		return &db;
	}

private:
	DatabaseInstance &db;
};

//! Remote files being written, and the bytes written to them so far
struct PendingUploads {
	idx_t files = 0;
	idx_t bytes = 0;
};

class DatabaseFileSystem : public OpenerFileSystem {
public:
	//! Without [checks_access_p], for the files the database keeps itself, which enable_external_access does not
	//! restrict
	DatabaseFileSystem(DatabaseInstance &db_p, bool checks_access_p)
	    : db(db_p), database_opener(db_p), checks_access(checks_access_p) {
	}

	FileSystem &GetFileSystem() const override {
		auto &config = DBConfig::GetConfig(db);
		return *config.file_system;
	}
	optional_ptr<FileOpener> GetOpener() const override {
		return &database_opener;
	}
	bool ChecksAccess() const override {
		return checks_access;
	}

	//! A remote file opens in the external file cache, without asking the store for its metadata when the cache knows
	//! a fresh version of it or [written] names its version
	std::shared_ptr<InputFile> OpenBlockFile(const std::string &path,
	                                    optional_ptr<const WrittenFile> written = nullptr) override;
	//! With the external file cache enabled, a remote file is uploaded through a writer that keeps the blocks it fills
	//! in the cache for the file's readers
	std::unique_ptr<FileWriter> OpenFileWriter(const std::string &path, optional_ptr<FileOpener> opener = nullptr) override;
	//! The remote files written through such writers whose upload has not completed
	static PendingUploads GetPendingUploads();
	//! Writing, moving or removing a remote file, or removing a directory it is in, drops its blocks from the cache
	void MoveFile(const std::string &source, const std::string &target, optional_ptr<FileOpener> opener) override;
	void CopyFile(const std::string &source, const std::string &target, optional_ptr<FileOpener> opener) override;
	void RemoveFile(const std::string &filename, optional_ptr<FileOpener> opener) override;
	bool TryRemoveFile(const std::string &filename, optional_ptr<FileOpener> opener) override;
	void RemoveFiles(const std::vector<std::string> &filenames, optional_ptr<FileOpener> opener) override;
	bool RemoveDirectoryExtended(const std::string &directory, const RemoveDirectoryOptions &options,
	                             optional_ptr<FileOpener> opener) override;

protected:
	std::unique_ptr<FileHandle> OpenFileExtended(const OpenFileInfo &file, FileOpenFlags flags,
	                                        optional_ptr<FileOpener> opener = nullptr) override;

private:
	void ForgetRemoteFile(const std::string &path);

	DatabaseInstance &db;
	mutable DatabaseFileOpener database_opener;
	const bool checks_access;
};

class LocalDatabaseFileSystem : public OpenerFileSystem {
public:
	explicit LocalDatabaseFileSystem(DatabaseInstance &db_p);

	FileSystem &GetFileSystem() const override;
	optional_ptr<FileOpener> GetOpener() const override {
		return &database_opener;
	}
	//! The file system itself, without the opener and the access checks
	LocalFileSystem &Unwrap() const {
		return local_fs;
	}

private:
	DatabaseInstance &db;
	std::unique_ptr<LocalFileSystem> owned_file_system;
	LocalFileSystem &local_fs;
	mutable DatabaseFileOpener database_opener;
};

} // namespace duckdb
