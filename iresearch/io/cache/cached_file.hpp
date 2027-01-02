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

#include <memory>
#include <optional>
#include <span>

#include "iresearch/io/cache/caching_file_system.hpp"
#include "iresearch/io/cache/caching_mode.hpp"
#include "iresearch/io/cache/read_ahead.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/opener.hpp"

namespace duckdb {

class CachedFile final : public FileHandle {
 public:
  CachedFile(FileSystem& source, const OpenFileInfo& path,
             const FileOpenFlags& flags, optional_ptr<FileOpener> opener);

  static std::unique_ptr<FileHandle> Open(FileSystem& source,
                                          const OpenFileInfo& path,
                                          FileOpenFlags flags,
                                          optional_ptr<FileOpener> opener);
  static optional_ptr<CachingFileHandle> HandleOf(FileHandle& file);

  bool CanSeek() override { return _handle->CanSeek(); }
  bool IsAnonymousInput() const override { return _handle->IsAnonymousInput(); }
  bool IsPipe() override { return _source.IsPipe(path); }
  void Close() override;

  CachingFileHandle& Handle() { return *_handle; }
  ReadAhead& Ahead();

 private:
  FileSystem& _source;
  std::unique_ptr<CachingFileHandle> _handle;
  std::optional<ReadAheadFile> _ahead_file;
  std::optional<ReadAhead> _ahead;
};

}  // namespace duckdb
