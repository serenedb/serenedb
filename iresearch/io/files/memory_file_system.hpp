////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <memory>
#include <span>
#include <string_view>

#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/memory_mapped_file.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

struct MemoryFile;

//! Files that exist only in memory, under memory:// paths, each written once
//! from start to end through OpenFileWriter and never changed after. The
//! instance a database registers keeps them in unbacked blocks of its external
//! file cache, which spill instead of being dropped, so they can grow past the
//! cache, until Compact replaces a file by one buffer-managed allocation that
//! maps in place; a private instance keeps each file in one heap allocation,
//! which maps in place once written. AddFile makes a file of memory its caller
//! keeps for as long as the file system. A directory is a path prefix: it
//! exists while a file is under it, and listing or removing it goes through
//! every file, which only a dropped index and tests do.
enum class MemoryFileBacking : uint8_t {
  HEAP,
  BLOCKS,
};

class MemoryFileSystem : public FileSystem {
 public:
  static constexpr const char* PREFIX = "memory://";

  explicit MemoryFileSystem(
    MemoryFileBacking backing_p = MemoryFileBacking::HEAP)
    : backing(backing_p) {}

  //! Opens a file for reading
  std::unique_ptr<FileHandle> OpenFile(
    const std::string& path, FileOpenFlags flags,
    optional_ptr<FileOpener> opener = nullptr) override;
  //! Maps a heap or compacted file, which stays pinned while mapped; a file in
  //! blocks is read with OpenBlockFile
  std::unique_ptr<MemoryMappedFile> MemoryMapFile(
    const OpenFileInfo& path, FileOpenFlags flags, const MMapOptions& options,
    optional_ptr<FileOpener> opener = nullptr) override;
  void Read(FileHandle& handle, void* buffer, int64_t nr_bytes,
            idx_t location) override;
  int64_t Read(FileHandle& handle, void* buffer, int64_t nr_bytes) override;
  int64_t GetFileSize(FileHandle& handle) override;
  timestamp_t GetLastModifiedTime(FileHandle& handle) override;
  FileType GetFileType(FileHandle& handle) override {
    return FileType::FILE_TYPE_REGULAR;
  }

  FileExistence TryDirectoryExists(
    const std::string& directory, optional_ptr<FileOpener> opener = nullptr,
    optional_ptr<irs::pg::SqlErrorData> error = nullptr) override;
  void CreateDirectory(const std::string& directory,
                       optional_ptr<FileOpener> opener = nullptr) override {}
  void RemoveDirectory(const std::string& directory,
                       optional_ptr<FileOpener> opener = nullptr) override;
  bool ListFiles(const std::string& directory,
                 absl::FunctionRef<void(const std::string&, bool)> callback,
                 FileOpener* opener = nullptr) override;
  FileExistence TryFileExists(
    const std::string& filename, optional_ptr<FileOpener> opener = nullptr,
    optional_ptr<irs::pg::SqlErrorData> error = nullptr) override {
    return Find(filename) ? FileExistence::EXISTS : FileExistence::MISSING;
  }
  void RemoveFile(const std::string& filename,
                  optional_ptr<FileOpener> opener = nullptr) override;
  bool TryRemoveFile(const std::string& filename,
                     optional_ptr<FileOpener> opener = nullptr) override;

  void Seek(FileHandle& handle, idx_t location) override;
  idx_t SeekPosition(FileHandle& handle) override;
  bool CanSeek(FileHandle&) override { return true; }
  bool OnDiskFile(FileHandle& handle) override { return false; }
  bool CanHandleFile(const std::string& fpath) override {
    return absl::StartsWith(fpath, PREFIX);
  }
  std::string GetName() const override { return "MemoryFileSystem"; }
  std::string PathSeparator(const std::string& path) override { return "/"; }

  //! Null for a heap or compacted file
  std::shared_ptr<InputFile> OpenBlockFile(
    const std::string& path,
    optional_ptr<const WrittenFile> written = nullptr) override;
  std::unique_ptr<FileWriter> OpenFileWriter(
    const std::string& path,
    optional_ptr<FileOpener> opener = nullptr) override;
  void Compact(std::span<const std::string> paths) override;
  void AddFile(const std::string& path, data_ptr_t data, idx_t size);
  //! Removes every file; the database calls it before its external file cache
  //! goes
  void Clear();

 private:
  friend class MemoryFileWriter;

  std::shared_ptr<MemoryFile> Find(std::string_view path);
  //! The file at [path]; when there is none, null if [null_if_missing], else an
  //! error that [verb] found none
  std::shared_ptr<MemoryFile> FindExisting(const std::string& path,
                                           const char* verb,
                                           bool null_if_missing);
  //! Puts [file] at its path
  void Install(std::shared_ptr<MemoryFile> file);
  //! Removes [file] from its path unless another file replaced it there
  void Unlink(const MemoryFile& file);
  static std::string_view Normalize(std::string_view path);

  const MemoryFileBacking backing;
  absl::Mutex lock;
  irs::containers::FlatHashMap<std::string, std::shared_ptr<MemoryFile>> files
    ABSL_GUARDED_BY(lock);
};

}  // namespace duckdb
