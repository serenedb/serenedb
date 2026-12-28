////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/io/files/local_file_system.hpp"
#include "iresearch/io/files/opener.hpp"
#include "iresearch/io/files/opener_file_system.hpp"

namespace duckdb {

class RuntimeFileOpener final : public FileOpener {
 public:
  void CheckAccess(const std::string& path, FileUse use) override {}
  Logger& GetLogger() const override;
  SettingLookupResult TryGetCurrentSetting(const Identifier& key,
                                           Value& result) override;
  optional_ptr<ClientContext> TryGetClientContext() override { return nullptr; }
};

//! Remote files being written, and the bytes written to them so far
struct PendingUploads {
  idx_t files = 0;
  idx_t bytes = 0;
};

class RuntimeFileSystem : public OpenerFileSystem {
 public:
  //! Without [checks_access_p], for the files the database keeps itself, which
  //! enable_external_access does not restrict
  explicit RuntimeFileSystem(bool checks_access_p)
    : checks_access(checks_access_p) {}

  FileSystem& GetFileSystem() const override;
  optional_ptr<FileOpener> GetOpener() const override { return &opener; }
  bool ChecksAccess() const override { return checks_access; }

  //! A file on an object store or a web server, which is read through the
  //! external file cache
  static bool IsRemote(std::string_view path);

  //! A remote file opens in the external file cache, without asking the store
  //! for its metadata when the cache knows a fresh version of it or [written]
  //! names its version
  std::shared_ptr<InputFile> OpenBlockFile(
    const std::string& path,
    optional_ptr<const WrittenFile> written = nullptr) override;
  //! With the external file cache enabled, a remote file is uploaded through a
  //! writer that keeps the blocks it fills in the cache for the file's readers
  std::unique_ptr<FileWriter> OpenFileWriter(
    const std::string& path,
    optional_ptr<FileOpener> opener = nullptr) override;
  //! The remote files written through such writers whose upload has not
  //! completed
  static PendingUploads GetPendingUploads();
  //! Writing, moving or removing a remote file, or removing a directory it is
  //! in, drops its blocks from the cache
  void MoveFile(const std::string& source, const std::string& target,
                optional_ptr<FileOpener> opener) override;
  void CopyFile(const std::string& source, const std::string& target,
                optional_ptr<FileOpener> opener) override;
  void RemoveFile(const std::string& filename,
                  optional_ptr<FileOpener> opener) override;
  bool TryRemoveFile(const std::string& filename,
                     optional_ptr<FileOpener> opener) override;
  void RemoveFiles(std::span<const std::string> filenames,
                   optional_ptr<FileOpener> opener) override;
  bool RemoveDirectoryExtended(const std::string& directory,
                               const RemoveDirectoryOptions& options,
                               optional_ptr<FileOpener> opener) override;

 protected:
  std::unique_ptr<FileHandle> OpenFileExtended(
    const OpenFileInfo& file, FileOpenFlags flags,
    optional_ptr<FileOpener> opener = nullptr) override;

 private:
  void ForgetRemoteFile(const std::string& path);

  mutable RuntimeFileOpener opener;
  const bool checks_access;
};

class RuntimeLocalFileSystem : public OpenerFileSystem {
 public:
  RuntimeLocalFileSystem();

  FileSystem& GetFileSystem() const override;
  optional_ptr<FileOpener> GetOpener() const override { return &opener; }

 private:
  std::unique_ptr<FileSystem> owned_file_system;
  FileSystem& local_fs;
  mutable RuntimeFileOpener opener;
};

}  // namespace duckdb
