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

#include <absl/strings/str_cat.h>

#include "iresearch/common/enums/role_capability.hpp"
#include "iresearch/common/file_system.hpp"

namespace duckdb {

class MultiFileList;

// The OpenerFileSystem is wrapper for a file system that pushes an appropriate
// FileOpener into the various API calls
class OpenerFileSystem : public FileSystem {
 public:
  virtual FileSystem& GetFileSystem() const = 0;
  virtual optional_ptr<FileOpener> GetOpener() const = 0;
  //! Whether a path must pass enable_external_access and the allowed paths and
  //! directories
  virtual bool ChecksAccess() const { return true; }

  void VerifyNoOpener(optional_ptr<FileOpener> opener);
  void VerifyCanAccessDirectory(const std::string& path,
                                RoleCapability sufficient);
  void VerifyCanAccessFile(const std::string& path, RoleCapability sufficient);

  //! Whether the path is the connection of the client that runs the statement,
  //! not a file
  static bool IsClientStream(const std::string& path) {
    return path == "/dev/stdin" || path == "/dev/stdout";
  }
  void Read(FileHandle& handle, void* buffer, int64_t nr_bytes,
            idx_t location) override {
    GetFileSystem().Read(handle, buffer, nr_bytes, location);
  }
  void ReadScattered(FileHandle& handle,
                     std::span<const FileReadTarget> targets,
                     idx_t location) override {
    GetFileSystem().ReadScattered(handle, targets, location);
  }
  void ReadStreamed(FileHandle& handle, std::span<const FileReadTarget> targets,
                    idx_t location, FileReadProgress& progress) override {
    GetFileSystem().ReadStreamed(handle, targets, location, progress);
  }

  void Write(FileHandle& handle, void* buffer, int64_t nr_bytes,
             idx_t location) override {
    throw InternalException("writing on the OpenerFileSystem is undefined");
  }

  int64_t Read(FileHandle& handle, void* buffer, int64_t nr_bytes) override {
    return GetFileSystem().Read(handle, buffer, nr_bytes);
  }

  int64_t Write(FileHandle& handle, void* buffer, int64_t nr_bytes) override {
    return GetFileSystem().Write(handle, buffer, nr_bytes);
  }

  int64_t GetFileSize(FileHandle& handle) override {
    return GetFileSystem().GetFileSize(handle);
  }
  timestamp_t GetLastModifiedTime(FileHandle& handle) override {
    return GetFileSystem().GetLastModifiedTime(handle);
  }
  std::string GetVersionTag(FileHandle& handle) override {
    return GetFileSystem().GetVersionTag(handle);
  }
  FileType GetFileType(FileHandle& handle) override {
    return GetFileSystem().GetFileType(handle);
  }
  FileMetadata Stats(FileHandle& handle) override {
    return GetFileSystem().Stats(handle);
  }

  void Truncate(FileHandle& handle, int64_t new_size) override {
    GetFileSystem().Truncate(handle, new_size);
  }

  void FileSync(FileHandle& handle) override {
    GetFileSystem().FileSync(handle);
  }

  void HintWriteback(FileHandle& handle, idx_t location,
                     idx_t nr_bytes) override {
    GetFileSystem().HintWriteback(handle, location, nr_bytes);
  }

  void SyncDirectory(const std::string& directory,
                     optional_ptr<FileOpener> opener) override {
    VerifyNoOpener(opener);
    VerifyCanAccessDirectory(directory, RoleCapability::WriteServerFiles);
    GetFileSystem().SyncDirectory(directory, GetOpener());
  }
  void SyncFiles(const std::vector<std::string>& paths,
                 optional_ptr<FileOpener> opener) override {
    VerifyNoOpener(opener);
    for (auto& path : paths) {
      VerifyCanAccessFile(path, RoleCapability::WriteServerFiles);
    }
    GetFileSystem().SyncFiles(paths, GetOpener());
  }

  FileExistence TryDirectoryExists(const std::string& directory,
                                   optional_ptr<FileOpener> opener,
                                   optional_ptr<ErrorData> error) override {
    VerifyNoOpener(opener);
    try {
      VerifyCanAccessDirectory(directory, RoleCapability::ReadServerFiles |
                                            RoleCapability::WriteServerFiles);
    } catch (std::exception& ex) {
      return ClassifyExistenceFailure(ex, error);
    }
    return GetFileSystem().TryDirectoryExists(directory, GetOpener(), error);
  }
  void CreateDirectory(const std::string& directory,
                       optional_ptr<FileOpener> opener) override {
    CreateDirectoryExtended(directory, {CreateDirectoryMode::SINGLE}, opener);
  }
  bool CreateDirectoryExtended(const std::string& directory,
                               const CreateDirectoryOptions& options,
                               optional_ptr<FileOpener> opener) override {
    if (options.mode == CreateDirectoryMode::RECURSIVE) {
      return FileSystem::CreateDirectoryExtended(directory, options, opener);
    }
    VerifyNoOpener(opener);
    VerifyCanAccessDirectory(directory, RoleCapability::WriteServerFiles);
    return GetFileSystem().CreateDirectoryExtended(directory, options,
                                                   GetOpener());
  }
  void CreateDirectoriesRecursive(
    const std::string& path,
    optional_ptr<FileOpener> opener = nullptr) override {
    CreateDirectoryExtended(path, {CreateDirectoryMode::RECURSIVE}, opener);
  }

  void RemoveDirectory(const std::string& directory,
                       optional_ptr<FileOpener> opener) override {
    RemoveDirectoryExtended(directory, {RemoveDirectoryMode::RECURSIVE},
                            opener);
  }
  bool RemoveDirectoryExtended(const std::string& directory,
                               const RemoveDirectoryOptions& options,
                               optional_ptr<FileOpener> opener) override {
    VerifyNoOpener(opener);
    VerifyCanAccessDirectory(directory, RoleCapability::WriteServerFiles);
    return GetFileSystem().RemoveDirectoryExtended(directory, options,
                                                   GetOpener());
  }

  void MoveFile(const std::string& source, const std::string& target,
                optional_ptr<FileOpener> opener) override {
    VerifyNoOpener(opener);
    VerifyCanAccessFile(source, RoleCapability::WriteServerFiles);
    VerifyCanAccessFile(target, RoleCapability::WriteServerFiles);
    GetFileSystem().MoveFile(source, target, GetOpener());
  }

  void CopyFile(const std::string& source, const std::string& target,
                optional_ptr<FileOpener> opener) override {
    VerifyNoOpener(opener);
    VerifyCanAccessFile(source, RoleCapability::ReadServerFiles);
    VerifyCanAccessFile(target, RoleCapability::WriteServerFiles);
    GetFileSystem().CopyFile(source, target, GetOpener());
  }

  bool DirectoryExists(const std::string& directory) {
    return FileSystem::DirectoryExists(directory, nullptr);
  }
  void CreateDirectory(const std::string& directory) {
    CreateDirectory(directory, nullptr);
  }
  bool CreateDirectoryExtended(const std::string& directory,
                               const CreateDirectoryOptions& options) {
    return CreateDirectoryExtended(directory, options, nullptr);
  }
  void RemoveDirectory(const std::string& directory) {
    RemoveDirectory(directory, nullptr);
  }
  bool RemoveDirectoryExtended(const std::string& directory,
                               const RemoveDirectoryOptions& options) {
    return RemoveDirectoryExtended(directory, options, nullptr);
  }
  void MoveFile(const std::string& source, const std::string& target) {
    MoveFile(source, target, nullptr);
  }
  std::optional<FileMetadata> GetStatsIfExists(const OpenFileInfo& file) {
    return GetStatsIfExists(file, nullptr);
  }
  bool FileExists(const std::string& filename) {
    return FileSystem::FileExists(filename, nullptr);
  }
  bool IsPipe(const std::string& filename) { return IsPipe(filename, nullptr); }
  void RemoveFile(const std::string& filename) {
    RemoveFile(filename, nullptr);
  }
  bool TryRemoveFile(const std::string& filename) {
    return TryRemoveFile(filename, nullptr);
  }
  void RemoveFiles(const std::vector<std::string>& filenames) {
    RemoveFiles(filenames, nullptr);
  }

  std::string GetHomeDirectory() override {
    return FileSystem::GetHomeDirectory(GetOpener());
  }

  std::string ExpandPath(const std::string& path) override {
    return FileSystem::ExpandPath(path, GetOpener());
  }

  FileExistence TryFileExists(const std::string& filename,
                              optional_ptr<FileOpener> opener,
                              optional_ptr<ErrorData> error) override {
    VerifyNoOpener(opener);
    try {
      VerifyCanAccessFile(filename, RoleCapability::ReadServerFiles |
                                      RoleCapability::WriteServerFiles);
    } catch (std::exception& ex) {
      return ClassifyExistenceFailure(ex, error);
    }
    return GetFileSystem().TryFileExists(filename, GetOpener(), error);
  }

  std::optional<FileMetadata> GetStatsIfExists(
    const OpenFileInfo& file, optional_ptr<FileOpener> opener) override {
    VerifyNoOpener(opener);
    VerifyCanAccessFile(file.path, RoleCapability::ReadServerFiles |
                                     RoleCapability::WriteServerFiles);
    return GetFileSystem().GetStatsIfExists(file, GetOpener());
  }

  bool IsPipe(const std::string& filename,
              optional_ptr<FileOpener> opener) override {
    VerifyNoOpener(opener);
    return GetFileSystem().IsPipe(filename, GetOpener());
  }
  void RemoveFile(const std::string& filename,
                  optional_ptr<FileOpener> opener) override {
    VerifyNoOpener(opener);
    VerifyCanAccessFile(filename, RoleCapability::WriteServerFiles);
    GetFileSystem().RemoveFile(filename, GetOpener());
  }

  bool TryRemoveFile(const std::string& filename,
                     optional_ptr<FileOpener> opener) override {
    VerifyNoOpener(opener);
    VerifyCanAccessFile(filename, RoleCapability::WriteServerFiles);
    return GetFileSystem().TryRemoveFile(filename, GetOpener());
  }

  void RemoveFiles(const std::vector<std::string>& filenames,
                   optional_ptr<FileOpener> opener) override {
    VerifyNoOpener(opener);
    for (const auto& filename : filenames) {
      VerifyCanAccessFile(filename, RoleCapability::WriteServerFiles);
    }
    GetFileSystem().RemoveFiles(filenames, GetOpener());
  }

  std::string PathSeparator(const std::string& path) override {
    return GetFileSystem().PathSeparator(path);
  }

  std::vector<OpenFileInfo> Glob(const std::string& path,
                                 FileOpener* opener = nullptr) override {
    VerifyNoOpener(opener);
    VerifyCanAccessFile(path, RoleCapability::ReadServerFiles);
    return GetFileSystem().Glob(path, GetOpener().get());
  }

  std::string GetName() const override {
    return absl::StrCat("OpenerFileSystem - ", GetFileSystem().GetName());
  }

  void RegisterSubSystem(std::unique_ptr<FileSystem> sub_fs) override {
    GetFileSystem().RegisterSubSystem(std::move(sub_fs));
  }

  void RegisterCompressionFilesystem(
    std::unique_ptr<CompressedFileSystem> fs) override;
  optional_ptr<CompressedFileSystem> GetCompressedFileSystem(
    const FileCompressionType& compression, const std::string& path) override {
    return GetFileSystem().GetCompressedFileSystem(compression, path);
  }

  void UnregisterSubSystem(const std::string& name) override {
    GetFileSystem().UnregisterSubSystem(name);
  }

  std::unique_ptr<FileSystem> ExtractSubSystem(
    const std::string& name) override {
    return GetFileSystem().ExtractSubSystem(name);
  }

  std::vector<std::string> ListSubSystems() override {
    return GetFileSystem().ListSubSystems();
  }

 protected:
  std::unique_ptr<FileHandle> OpenFileExtended(
    const OpenFileInfo& file, FileOpenFlags flags,
    optional_ptr<FileOpener> opener = nullptr) override {
    VerifyNoOpener(opener);
    VerifyCanAccessFile(file.path, flags.OpenForWriting()
                                     ? RoleCapability::WriteServerFiles
                                     : RoleCapability::ReadServerFiles);
    return GetFileSystem().OpenFile(file, flags, GetOpener());
  }

  bool SupportsOpenFileExtended() const override { return true; }

 public:
  std::unique_ptr<MemoryMappedFile> MemoryMapFile(
    const OpenFileInfo& path, FileOpenFlags flags, const MMapOptions& options,
    optional_ptr<FileOpener> opener = nullptr) override;
  std::shared_ptr<InputFile> OpenBlockFile(
    const std::string& path,
    optional_ptr<const WrittenFile> written = nullptr) override;
  std::unique_ptr<FileWriter> OpenFileWriter(
    const std::string& path,
    optional_ptr<FileOpener> opener = nullptr) override;
  void Compact(const std::vector<std::string>& paths) override;

 protected:
  bool ListFilesExtended(
    const std::string& directory,
    const std::function<void(OpenFileInfo& info)>& callback,
    optional_ptr<FileOpener> opener, const ListFilesOptions& options) override {
    VerifyNoOpener(opener);
    VerifyCanAccessDirectory(directory, RoleCapability::ReadServerFiles);
    return GetFileSystem().ListFiles(directory, callback, GetOpener().get(),
                                     options);
  }

  bool SupportsListFilesExtended() const override { return true; }

  std::unique_ptr<MultiFileList> GlobFilesExtended(
    const std::string& path, const FileGlobInput& input,
    optional_ptr<FileOpener> opener) override;

  bool SupportsGlobExtended() const override { return true; }

  std::string CanonicalizePath(
    const std::string& path_p,
    optional_ptr<FileOpener> opener = nullptr) override {
    VerifyNoOpener(opener);
    return GetFileSystem().CanonicalizePath(path_p, GetOpener());
  }

 private:
  void VerifyCanAccessFileInternal(const std::string& path, FileType type,
                                   RoleCapability sufficient);
};

}  // namespace duckdb
