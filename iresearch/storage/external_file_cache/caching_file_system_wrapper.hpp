////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <memory>
#include <span>

#include "iresearch/common/file_opener.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/storage/caching_mode.hpp"
#include "iresearch/storage/external_file_cache/caching_file_system.hpp"

namespace duckdb {

// Forward declaration.
class CachingFileSystemWrapper;
struct CachingFileHandle;
class RemoteRowSource;
class RowSourceCursor;

//! CachingFileHandleWrapper wraps CachingFileHandle to conform to FileHandle
//! API.
class CachingFileHandleWrapper : public FileHandle {
  friend class CachingFileSystemWrapper;

 public:
  CachingFileHandleWrapper(
    std::shared_ptr<CachingFileSystemWrapper> file_system,
    std::unique_ptr<CachingFileHandle> handle, const FileOpenFlags& flags);

  ~CachingFileHandleWrapper() override;

  bool IsAnonymousInput() const override {
    return caching_handle->IsAnonymousInput();
  }

  void Close() override;

 private:
  // CachingFileSystem is not kept within VFS as other filesystems, so sometimes
  // it's necessary to pin it inside of file handle and ensure it's valid.
  std::shared_ptr<CachingFileSystemWrapper> caching_file_system;

  std::unique_ptr<CachingFileHandle> caching_handle;
  std::unique_ptr<RemoteRowSource> ahead_source;
  std::unique_ptr<RowSourceCursor> ahead;
};

//! [CachingFileSystemWrapper] is an adapter class, which wraps
//! [CachingFileSystem] to conform to FileSystem API. Different from
//! [CachingFileSystem], which returns pins of the cache's blocks to achieve
//! zero-copy on read, the wrapper class always copies requested bytes into the
//! provided address.
//!
//! NOTICE: Currently only read and seek operations are supported, write
//! operations are disabled.
class CachingFileSystemWrapper
  : public FileSystem,
    public std::enable_shared_from_this<CachingFileSystemWrapper> {
 public:
  explicit CachingFileSystemWrapper(
    FileSystem& file_system, CachingMode mode = CachingMode::CACHE_REMOTE_ONLY);
  ~CachingFileSystemWrapper() override;

  std::string GetName() const override;

  static optional_ptr<CachingFileHandle> CachingHandle(FileHandle& handle);

  std::unique_ptr<FileHandle> OpenFile(
    const std::string& path, FileOpenFlags flags,
    optional_ptr<FileOpener> opener = nullptr) override;
  std::unique_ptr<FileHandle> OpenFile(
    const OpenFileInfo& path, FileOpenFlags flags,
    optional_ptr<FileOpener> opener = nullptr);

  void Read(FileHandle& handle, void* buffer, int64_t nr_bytes,
            idx_t location) override;
  void ReadInPlace(FileHandle& handle, idx_t nr_bytes, idx_t location) override;
  void Write(FileHandle& handle, void* buffer, int64_t nr_bytes,
             idx_t location) override;
  int64_t Read(FileHandle& handle, void* buffer, int64_t nr_bytes) override;
  int64_t Write(FileHandle& handle, void* buffer, int64_t nr_bytes) override;
  bool Trim(FileHandle& handle, idx_t offset_bytes,
            idx_t length_bytes) override;

  int64_t GetFileSize(FileHandle& handle) override;
  timestamp_t GetLastModifiedTime(FileHandle& handle) override;
  std::string GetVersionTag(FileHandle& handle) override;
  FileType GetFileType(FileHandle& handle) override;
  FileMetadata Stats(FileHandle& handle) override;
  std::optional<FileMetadata> GetStatsIfExists(
    const OpenFileInfo& file,
    optional_ptr<FileOpener> opener = nullptr) override;
  void Truncate(FileHandle& handle, int64_t new_size) override;
  void FileSync(FileHandle& handle) override;
  void SyncDirectory(const std::string& directory,
                     optional_ptr<FileOpener> opener = nullptr) override;
  void SyncFiles(std::span<const std::string> paths,
                 optional_ptr<FileOpener> opener = nullptr) override;

  FileExistence TryDirectoryExists(
    const std::string& directory, optional_ptr<FileOpener> opener = nullptr,
    optional_ptr<ErrorData> error = nullptr) override;
  void CreateDirectory(const std::string& directory,
                       optional_ptr<FileOpener> opener = nullptr) override;
  bool CreateDirectoryExtended(
    const std::string& directory, const CreateDirectoryOptions& options,
    optional_ptr<FileOpener> opener = nullptr) override;
  void CreateDirectoriesRecursive(
    const std::string& path,
    optional_ptr<FileOpener> opener = nullptr) override;
  void RemoveDirectory(const std::string& directory,
                       optional_ptr<FileOpener> opener = nullptr) override;
  bool RemoveDirectoryExtended(
    const std::string& directory, const RemoveDirectoryOptions& options,
    optional_ptr<FileOpener> opener = nullptr) override;

  bool ListFiles(const std::string& directory,
                 const std::function<void(const std::string&, bool)>& callback,
                 FileOpener* opener = nullptr) override;

  void MoveFile(const std::string& source, const std::string& target,
                optional_ptr<FileOpener> opener = nullptr) override;
  void CopyFile(const std::string& source, const std::string& target,
                optional_ptr<FileOpener> opener = nullptr) override;
  FileExistence TryFileExists(const std::string& filename,
                              optional_ptr<FileOpener> opener = nullptr,
                              optional_ptr<ErrorData> error = nullptr) override;
  bool IsPipe(const std::string& filename,
              optional_ptr<FileOpener> opener = nullptr) override;
  void RemoveFile(const std::string& filename,
                  optional_ptr<FileOpener> opener = nullptr) override;
  bool TryRemoveFile(const std::string& filename,
                     optional_ptr<FileOpener> opener = nullptr) override;

  std::string GetHomeDirectory() override;
  std::string ExpandPath(const std::string& path) override;
  std::string PathSeparator(const std::string& path) override;

  std::vector<OpenFileInfo> Glob(const std::string& path,
                                 FileOpener* opener = nullptr) override;

  void RegisterSubSystem(std::unique_ptr<FileSystem> sub_fs) override;
  void RegisterCompressionFilesystem(
    std::unique_ptr<CompressedFileSystem> fs) override;
  void UnregisterSubSystem(const std::string& name) override;
  std::unique_ptr<FileSystem> ExtractSubSystem(
    const std::string& name) override;
  std::vector<std::string> ListSubSystems() override;
  bool CanHandleFile(const std::string& fpath) override;

  void Seek(FileHandle& handle, idx_t location) override;
  void Reset(FileHandle& handle) override;
  idx_t SeekPosition(FileHandle& handle) override;

  bool IsManuallySet() override;
  bool CanSeek(FileHandle&) override;
  bool OnDiskFile(FileHandle& handle) override;

  std::unique_ptr<FileHandle> OpenCompressedFile(
    QueryContext context, std::unique_ptr<FileHandle> handle,
    bool write) override;
  optional_ptr<CompressedFileSystem> GetCompressedFileSystem(
    const FileCompressionType& compression, const std::string& path) override;

 protected:
  std::unique_ptr<FileHandle> OpenFileExtended(
    const OpenFileInfo& path, FileOpenFlags flags,
    optional_ptr<FileOpener> opener) override;
  bool SupportsOpenFileExtended() const override;
  bool ListFilesExtended(
    const std::string& directory,
    const std::function<void(OpenFileInfo& info)>& callback,
    optional_ptr<FileOpener> opener, const ListFilesOptions& options) override;
  bool SupportsListFilesExtended() const override;

 private:
  bool ShouldUseCache(const std::string& path) const;

  // Return an optional caching file handle, if certain filepath is cached.
  CachingFileHandle* GetCachingHandleIfPossible(FileHandle& handle);

  CachingFileSystem caching_file_system;
  FileSystem& underlying_file_system;
  CachingMode caching_mode;
};

}  // namespace duckdb
