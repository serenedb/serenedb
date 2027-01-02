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

#include "iresearch/io/files/file_system.hpp"

namespace duckdb {

class PipeFileSystem : public FileSystem {
 public:
  static std::unique_ptr<FileHandle> OpenPipe(
    QueryContext context, std::unique_ptr<FileHandle> handle,
    optional_ptr<FileSystem> codecs = nullptr,
    FileCompressionType candidate = FileCompressionType::UNCOMPRESSED);

  int64_t Read(FileHandle& handle, void* buffer, int64_t nr_bytes) override;
  int64_t Write(FileHandle& handle, void* buffer, int64_t nr_bytes) override;

  int64_t GetFileSize(FileHandle& handle) override { return 0; }
  timestamp_t GetLastModifiedTime(FileHandle& handle) override;

  void Reset(FileHandle& handle) override;
  bool OnDiskFile(FileHandle& handle) override { return false; }
  bool WritesMayBlock(FileHandle& handle) override;
  bool IsPipe(const std::string& filename,
              optional_ptr<FileOpener> opener) override {
    return true;
  }
  void FileSync(FileHandle& handle) override {}

  std::string GetName() const override { return "PipeFileSystem"; }
};

}  // namespace duckdb
