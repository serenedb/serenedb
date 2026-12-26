//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/external_file_cache/caching_file_system_wrapper.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <memory>
#include "iresearch/common/file_opener.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/winapi.hpp"
#include "iresearch/storage/external_file_cache/caching_file_system.hpp"
#include "iresearch/storage/caching_mode.hpp"

namespace duckdb {

// Forward declaration.
class DatabaseInstance;
class CachingFileSystemWrapper;
struct CachingFileHandle;
class RemoteRowSource;
class RowSourceCursor;

//! CachingFileHandleWrapper wraps CachingFileHandle to conform to FileHandle API.
class CachingFileHandleWrapper : public FileHandle {
	friend class CachingFileSystemWrapper;

public:
	DUCKDB_API CachingFileHandleWrapper(std::shared_ptr<CachingFileSystemWrapper> file_system,
	                                    std::unique_ptr<CachingFileHandle> handle, const FileOpenFlags &flags);

	DUCKDB_API ~CachingFileHandleWrapper() override;

	bool IsAnonymousInput() const override {
		return caching_handle->IsAnonymousInput();
	}

	DUCKDB_API void Close() override;

private:
	// CachingFileSystem is not kept within VFS as other filesystems, so sometimes it's necessary to pin it inside of
	// file handle and ensure it's valid.
	std::shared_ptr<CachingFileSystemWrapper> caching_file_system;

	std::unique_ptr<CachingFileHandle> caching_handle;
	std::unique_ptr<RemoteRowSource> ahead_source;
	std::unique_ptr<RowSourceCursor> ahead;
};

//! [CachingFileSystemWrapper] is an adapter class, which wraps [CachingFileSystem] to conform to FileSystem API.
//! Different from [CachingFileSystem], which returns pins of the cache's blocks to achieve zero-copy on read,
//! the wrapper class always copies requested bytes into the provided address.
//!
//! NOTICE: Currently only read and seek operations are supported, write operations are disabled.
class CachingFileSystemWrapper : public FileSystem, public std::enable_shared_from_this<CachingFileSystemWrapper> {
public:
	DUCKDB_API CachingFileSystemWrapper(FileSystem &file_system, DatabaseInstance &db,
	                                    CachingMode mode = CachingMode::CACHE_REMOTE_ONLY);
	DUCKDB_API CachingFileSystemWrapper(FileSystem &file_system, optional_ptr<FileOpener> file_opener,
	                                    CachingMode mode = CachingMode::CACHE_REMOTE_ONLY);
	DUCKDB_API ~CachingFileSystemWrapper() override;

	DUCKDB_API std::string GetName() const override;

	DUCKDB_API static optional_ptr<CachingFileHandle> CachingHandle(FileHandle &handle);

	DUCKDB_API std::unique_ptr<FileHandle> OpenFile(const std::string &path, FileOpenFlags flags,
	                                           optional_ptr<FileOpener> opener = nullptr) override;
	DUCKDB_API std::unique_ptr<FileHandle> OpenFile(const OpenFileInfo &path, FileOpenFlags flags,
	                                           optional_ptr<FileOpener> opener = nullptr);

	DUCKDB_API void Read(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override;
	DUCKDB_API void ReadInPlace(FileHandle &handle, idx_t nr_bytes, idx_t location) override;
	DUCKDB_API void Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override;
	DUCKDB_API int64_t Read(FileHandle &handle, void *buffer, int64_t nr_bytes) override;
	DUCKDB_API int64_t Write(FileHandle &handle, void *buffer, int64_t nr_bytes) override;
	DUCKDB_API bool Trim(FileHandle &handle, idx_t offset_bytes, idx_t length_bytes) override;

	DUCKDB_API int64_t GetFileSize(FileHandle &handle) override;
	DUCKDB_API timestamp_t GetLastModifiedTime(FileHandle &handle) override;
	DUCKDB_API std::string GetVersionTag(FileHandle &handle) override;
	DUCKDB_API FileType GetFileType(FileHandle &handle) override;
	DUCKDB_API FileMetadata Stats(FileHandle &handle) override;
	DUCKDB_API std::optional<FileMetadata> GetStatsIfExists(const OpenFileInfo &file,
	                                                   optional_ptr<FileOpener> opener = nullptr) override;
	DUCKDB_API void Truncate(FileHandle &handle, int64_t new_size) override;
	DUCKDB_API void FileSync(FileHandle &handle) override;
	DUCKDB_API void SyncDirectory(const std::string &directory, optional_ptr<FileOpener> opener = nullptr) override;
	DUCKDB_API void SyncFiles(const std::vector<std::string> &paths, optional_ptr<FileOpener> opener = nullptr) override;

	DUCKDB_API FileExistence TryDirectoryExists(const std::string &directory, optional_ptr<FileOpener> opener = nullptr,
	                                            optional_ptr<ErrorData> error = nullptr) override;
	DUCKDB_API void CreateDirectory(const std::string &directory, optional_ptr<FileOpener> opener = nullptr) override;
	DUCKDB_API bool CreateDirectoryExtended(const std::string &directory, const CreateDirectoryOptions &options,
	                                        optional_ptr<FileOpener> opener = nullptr) override;
	DUCKDB_API void CreateDirectoriesRecursive(const std::string &path, optional_ptr<FileOpener> opener = nullptr) override;
	DUCKDB_API void RemoveDirectory(const std::string &directory, optional_ptr<FileOpener> opener = nullptr) override;
	DUCKDB_API bool RemoveDirectoryExtended(const std::string &directory, const RemoveDirectoryOptions &options,
	                                        optional_ptr<FileOpener> opener = nullptr) override;

	DUCKDB_API bool ListFiles(const std::string &directory, const std::function<void(const std::string &, bool)> &callback,
	                          FileOpener *opener = nullptr) override;

	DUCKDB_API void MoveFile(const std::string &source, const std::string &target,
	                         optional_ptr<FileOpener> opener = nullptr) override;
	DUCKDB_API void CopyFile(const std::string &source, const std::string &target,
	                         optional_ptr<FileOpener> opener = nullptr) override;
	DUCKDB_API FileExistence TryFileExists(const std::string &filename, optional_ptr<FileOpener> opener = nullptr,
	                                       optional_ptr<ErrorData> error = nullptr) override;
	DUCKDB_API bool IsPipe(const std::string &filename, optional_ptr<FileOpener> opener = nullptr) override;
	DUCKDB_API void RemoveFile(const std::string &filename, optional_ptr<FileOpener> opener = nullptr) override;
	DUCKDB_API bool TryRemoveFile(const std::string &filename, optional_ptr<FileOpener> opener = nullptr) override;

	DUCKDB_API std::string GetHomeDirectory() override;
	DUCKDB_API std::string ExpandPath(const std::string &path) override;
	DUCKDB_API std::string PathSeparator(const std::string &path) override;

	DUCKDB_API std::vector<OpenFileInfo> Glob(const std::string &path, FileOpener *opener = nullptr) override;

	DUCKDB_API void RegisterSubSystem(std::unique_ptr<FileSystem> sub_fs) override;
	DUCKDB_API void RegisterCompressionFilesystem(std::unique_ptr<CompressedFileSystem> fs) override;
	DUCKDB_API void UnregisterSubSystem(const std::string &name) override;
	DUCKDB_API std::unique_ptr<FileSystem> ExtractSubSystem(const std::string &name) override;
	DUCKDB_API std::vector<std::string> ListSubSystems() override;
	DUCKDB_API bool CanHandleFile(const std::string &fpath) override;

	DUCKDB_API void Seek(FileHandle &handle, idx_t location) override;
	DUCKDB_API void Reset(FileHandle &handle) override;
	DUCKDB_API idx_t SeekPosition(FileHandle &handle) override;

	DUCKDB_API bool IsManuallySet() override;
	DUCKDB_API bool CanSeek(FileHandle &) override;
	DUCKDB_API bool OnDiskFile(FileHandle &handle) override;

	DUCKDB_API std::unique_ptr<FileHandle> OpenCompressedFile(QueryContext context, std::unique_ptr<FileHandle> handle,
	                                                     bool write) override;
	DUCKDB_API optional_ptr<CompressedFileSystem> GetCompressedFileSystem(const FileCompressionType &compression,
	                                                                      const std::string &path) override;

	DUCKDB_API void SetDisabledFileSystems(const std::vector<std::string> &names) override;
	DUCKDB_API bool SubSystemIsDisabled(const std::string &name) override;
	DUCKDB_API bool IsDisabledForPath(const std::string &path) override;

protected:
	DUCKDB_API std::unique_ptr<FileHandle> OpenFileExtended(const OpenFileInfo &path, FileOpenFlags flags,
	                                                   optional_ptr<FileOpener> opener) override;
	DUCKDB_API bool SupportsOpenFileExtended() const override;
	DUCKDB_API bool ListFilesExtended(const std::string &directory, const std::function<void(OpenFileInfo &info)> &callback,
	                                  optional_ptr<FileOpener> opener, const ListFilesOptions &options) override;
	DUCKDB_API bool SupportsListFilesExtended() const override;

private:
	bool ShouldUseCache(const std::string &path) const;

	// Return an optional caching file handle, if certain filepath is cached.
	CachingFileHandle *GetCachingHandleIfPossible(FileHandle &handle);

	CachingFileSystem caching_file_system;
	FileSystem &underlying_file_system;
	CachingMode caching_mode;
};

} // namespace duckdb
