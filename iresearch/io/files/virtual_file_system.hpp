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

#include <array>
#include <map>
#include <span>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/utils/sync/atomic.hpp"

namespace duckdb {

optional_ptr<CompressedFileSystem> CompressionCandidate(
  FileSystem& fs, const std::string& path, const FileCompressionType& mode,
  QueryContext context);

// bunch of wrappers to allow registering protocol handlers
class VirtualFileSystem : public FileSystem {
 public:
  static constexpr idx_t MAX_SUB_SYSTEMS = 64;
  static constexpr idx_t MAX_COMPRESSION_SYSTEMS = 16;

  VirtualFileSystem();
  explicit VirtualFileSystem(std::unique_ptr<FileSystem>&& inner_file_system);
  ~VirtualFileSystem() override;

  void Read(FileHandle& handle, void* buffer, int64_t nr_bytes,
            idx_t location) override {
    handle.file_system.Read(handle, buffer, nr_bytes, location);
  }
  void ReadScattered(FileHandle& handle,
                     std::span<const FileReadTarget> targets,
                     idx_t location) override {
    handle.file_system.ReadScattered(handle, targets, location);
  }
  void ReadStreamed(FileHandle& handle, std::span<const FileReadTarget> targets,
                    idx_t location, FileReadProgress& progress) override {
    handle.file_system.ReadStreamed(handle, targets, location, progress);
  }
  void Write(FileHandle& handle, void* buffer, int64_t nr_bytes,
             idx_t location) override {
    handle.file_system.Write(handle, buffer, nr_bytes, location);
  }
  int64_t Read(FileHandle& handle, void* buffer, int64_t nr_bytes) override {
    return handle.file_system.Read(handle, buffer, nr_bytes);
  }
  int64_t Write(FileHandle& handle, void* buffer, int64_t nr_bytes) override {
    return handle.file_system.Write(handle, buffer, nr_bytes);
  }

  std::unique_ptr<MemoryMappedFile> MemoryMapFile(
    const OpenFileInfo& path, FileOpenFlags flags, const MMapOptions& options,
    optional_ptr<FileOpener> opener = nullptr) override;
  std::shared_ptr<InputFile> OpenBlockFile(
    const std::string& path,
    optional_ptr<const WrittenFile> written = nullptr) override {
    return FindFileSystem(path).OpenBlockFile(path, written);
  }
  std::unique_ptr<FileWriter> OpenFileWriter(
    const std::string& path,
    optional_ptr<FileOpener> opener = nullptr) override {
    return FindFileSystem(path).OpenFileWriter(path, opener);
  }
  void Compact(std::span<const std::string> paths) override;

  int64_t GetFileSize(FileHandle& handle) override {
    return handle.file_system.GetFileSize(handle);
  }
  timestamp_t GetLastModifiedTime(FileHandle& handle) override {
    return handle.file_system.GetLastModifiedTime(handle);
  }
  std::string GetVersionTag(FileHandle& handle) override {
    return handle.file_system.GetVersionTag(handle);
  }
  FileType GetFileType(FileHandle& handle) override {
    return handle.file_system.GetFileType(handle);
  }
  FileMetadata Stats(FileHandle& handle) override {
    return handle.file_system.Stats(handle);
  }
  std::optional<FileMetadata> GetStatsIfExists(
    const OpenFileInfo& file,
    optional_ptr<FileOpener> opener = nullptr) override {
    return FindFileSystem(file.path).GetStatsIfExists(file, opener);
  }

  void Truncate(FileHandle& handle, int64_t new_size) override {
    handle.file_system.Truncate(handle, new_size);
  }

  void FileSync(FileHandle& handle) override {
    handle.file_system.FileSync(handle);
  }
  void HintWriteback(FileHandle& handle, idx_t location,
                     idx_t nr_bytes) override {
    handle.file_system.HintWriteback(handle, location, nr_bytes);
  }
  void SyncDirectory(const std::string& directory,
                     optional_ptr<FileOpener> opener = nullptr) override {
    FindFileSystem(directory).SyncDirectory(directory, opener);
  }

  // need to look up correct fs for this
  FileExistence TryDirectoryExists(const std::string& directory,
                                   optional_ptr<FileOpener> opener,
                                   optional_ptr<ErrorData> error) override;
  void CreateDirectory(const std::string& directory,
                       optional_ptr<FileOpener> opener) override;
  bool CreateDirectoryExtended(
    const std::string& directory, const CreateDirectoryOptions& options,
    optional_ptr<FileOpener> opener = nullptr) override;
  void CreateDirectoriesRecursive(
    const std::string& path,
    optional_ptr<FileOpener> opener = nullptr) override;

  void RemoveDirectory(const std::string& directory,
                       optional_ptr<FileOpener> opener) override;
  bool RemoveDirectoryExtended(
    const std::string& directory, const RemoveDirectoryOptions& options,
    optional_ptr<FileOpener> opener = nullptr) override;

  void MoveFile(const std::string& source, const std::string& target,
                optional_ptr<FileOpener> opener) override {
    FindFileSystem(source).MoveFile(source, target, opener);
  }
  void CopyFile(const std::string& source, const std::string& target,
                optional_ptr<FileOpener> opener) override {
    FindFileSystem(source).CopyFile(source, target, opener);
  }

  FileExistence TryFileExists(const std::string& filename,
                              optional_ptr<FileOpener> opener,
                              optional_ptr<ErrorData> error) override;

  bool IsPipe(const std::string& filename,
              optional_ptr<FileOpener> opener) override {
    return FindFileSystem(filename).IsPipe(filename, opener);
  }
  void RemoveFile(const std::string& filename,
                  optional_ptr<FileOpener> opener) override {
    FindFileSystem(filename).RemoveFile(filename, opener);
  }
  bool TryRemoveFile(const std::string& filename,
                     optional_ptr<FileOpener> opener) override {
    return FindFileSystem(filename).TryRemoveFile(filename, opener);
  }
  void RemoveFiles(std::span<const std::string> filenames,
                   optional_ptr<FileOpener> opener) override;

  void RegisterSubSystem(std::unique_ptr<FileSystem> fs) override;
  std::string_view ObjectName(const std::string& path,
                              optional_ptr<FileOpener> opener) override {
    return FindFileSystem(path).ObjectName(path, opener);
  }
  void RegisterCompressionFilesystem(
    std::unique_ptr<CompressedFileSystem> fs) override;
  optional_ptr<CompressedFileSystem> GetCompressedFileSystem(
    const FileCompressionType& compression, const std::string& path) override {
    return FindCompressionFileSystem(compression, path);
  }
  void UnregisterSubSystem(const std::string& name) override;
  std::unique_ptr<FileSystem> ExtractSubSystem(
    const std::string& name) override;

  std::vector<std::string> ListSubSystems() override;

  FileSystem& GetDefaultFileSystem();

  std::string GetName() const override { return "VirtualFileSystem"; }

  std::string PathSeparator(const std::string& path) override {
    return FindFileSystem(path).PathSeparator(path);
  }

  std::string CanonicalizePath(const std::string& path_p,
                               optional_ptr<FileOpener> opener) override {
    return FindFileSystem(path_p).CanonicalizePath(path_p, opener);
  }

 protected:
  std::unique_ptr<FileHandle> OpenFileExtended(
    const OpenFileInfo& file, FileOpenFlags flags,
    optional_ptr<FileOpener> opener) override;
  bool SupportsOpenFileExtended() const override { return true; }

  bool ListFilesExtended(const std::string& directory,
                         absl::FunctionRef<void(OpenFileInfo& info)> callback,
                         optional_ptr<FileOpener> opener,
                         const ListFilesOptions& options) override;

  bool SupportsListFilesExtended() const override { return true; }

  std::unique_ptr<MultiFileList> GlobFilesExtended(
    const std::string& path, const FileGlobInput& input,
    optional_ptr<FileOpener> opener) override;
  bool SupportsGlobExtended() const override { return true; }

 private:
  struct SubSystem {
    std::atomic<FileSystem*> file_system{nullptr};
    std::string name;
    std::unique_ptr<FileSystem> owner;
  };

  struct CompressionSystem {
    std::atomic<CompressedFileSystem*> file_system{nullptr};
    std::string compression;
    std::unique_ptr<CompressedFileSystem> owner;
  };

  FileSystem& FindFileSystem(const std::string& path);
  optional_ptr<SubSystem> FindRegistered(const std::string& name);
  // Return nullptr if compression is not involved, throw exception if
  // compression is requested but no usable filesystem gets registered.
  optional_ptr<CompressedFileSystem> FindCompressionFileSystem(
    const FileCompressionType& compression, const std::string& path);

 private:
  absl::Mutex registry_lock;
  SubSystem default_file_system;
  std::array<SubSystem, MAX_SUB_SYSTEMS> sub_systems;
  std::atomic<idx_t> sub_system_count{0};
  std::array<CompressionSystem, MAX_COMPRESSION_SYSTEMS> compression_systems;
  std::atomic<idx_t> compression_system_count{0};
};

}  // namespace duckdb
