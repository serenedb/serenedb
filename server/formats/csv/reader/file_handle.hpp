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

#include <absl/synchronization/mutex.h>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "server/formats/encoding/file_decoder.hpp"

namespace duckdb {

class Allocator;
class FileSystem;
struct CSVReaderOptions;

class CSVFileHandle {
 public:
  CSVFileHandle(ClientContext& context,
                std::unique_ptr<FileHandle> file_handle_p,
                const OpenFileInfo& file, const CSVReaderOptions& options);

  absl::Mutex main_mutex;

  bool CanSeek() const { return can_seek; }
  bool OnDiskFile() const { return on_disk_file; }
  bool IsPipe() const { return is_pipe; }

  void Reset();

  idx_t FileSize() const { return file_size; }

  //! Whether buffer byte ranges follow deterministically from the file size
  //! (i.e., seekable+uncompressed+utf-8+not a pipe)
  bool HasKnownBufferRanges() const;

  bool FinishedReading() const { return finished; }

  idx_t Read(void* buffer, idx_t nr_bytes);

  //! Random-access read that bypasses the handle's seek state, only valid for
  //! files with known buffer ranges
  void ReadAt(void* buffer, idx_t nr_bytes, idx_t position);
  FileHandle& Handle() const { return *file_handle; }

  static std::unique_ptr<FileHandle> OpenFileHandle(
    FileSystem& fs, Allocator& allocator, const OpenFileInfo& file,
    FileCompressionType compression, CachingMode caching_mode);
  static std::unique_ptr<CSVFileHandle> OpenFile(
    ClientContext& context, const OpenFileInfo& file,
    const CSVReaderOptions& options, CachingMode caching_mode);
  FileCompressionType compression_type;

  double GetProgress() const {
    return static_cast<double>(file_handle->GetProgress());
  }
  //! The number of (decompressed) bytes that have been read from the file
  idx_t UncompressedBytesRead() const {
    return uncompressed_bytes_read.load(std::memory_order_relaxed);
  }

  void IgnoreChecksums();

 private:
  QueryContext context;
  std::unique_ptr<FileHandle> file_handle;
  CSVEncoder encoder;
  const OpenFileInfo file;
  const bool postgres_errors;
  bool can_seek = false;
  bool on_disk_file = false;
  bool is_pipe = false;
  //! If we finished reading the file
  bool finished = false;
  std::atomic<idx_t> uncompressed_bytes_read{0};

  idx_t file_size = 0;

  idx_t requested_bytes = 0;
};

}  // namespace duckdb
