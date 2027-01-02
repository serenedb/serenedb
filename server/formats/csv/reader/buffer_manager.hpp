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

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/formats/csv/reader/file_handle.hpp"
#include "server/formats/csv/reader/options.hpp"

namespace duckdb {

class CSVBuffer;
class MappedRowSource;

//! This class is used to manage the CSV buffers.  Buffers are cached when used
//! for auto detection. When parsing, buffer are not cached and just returned.
//! A CSV Buffer Manager is created for each separate CSV File.
class CSVBufferManager {
 public:
  CSVBufferManager(ClientContext& context, const CSVReaderOptions& options,
                   const OpenFileInfo& file, bool per_file_single_threaded,
                   std::unique_ptr<CSVFileHandle> file_handle);
  virtual ~CSVBufferManager() = default;

  //! Opens the file and creates the buffer manager matching its layout
  static std::shared_ptr<CSVBufferManager> Open(
    ClientContext& context, const CSVReaderOptions& options,
    const OpenFileInfo& file, bool per_file_single_threaded = false,
    std::unique_ptr<CSVFileHandle> file_handle = nullptr);

  //! Returns a buffer from a buffer id (starting from 0). If it's in the
  //! auto-detection then we cache new buffers Otherwise we remove them from the
  //! cache if they are already there, or just return them bypassing the cache.
  virtual std::shared_ptr<CSVBufferHandle> GetBuffer(
    const idx_t buffer_idx) = 0;
  virtual void ResetBuffer(const idx_t buffer_idx) = 0;
  //! If this buffer manager is done. In the context of a buffer manager it
  //! means that it read all buffers at least once.
  virtual bool Done() const = 0;
  virtual optional_idx KnownEnd() { return optional_idx(); }
  idx_t ReadBuffered(char* data, idx_t count, idx_t offset,
                     bool cached_only = false);
  virtual idx_t ReadInOrder(char* data, idx_t count, idx_t offset) {
    return ReadBuffered(data, count, offset);
  }
  virtual std::shared_ptr<CSVBufferHandle> CachedBuffer(
    const idx_t buffer_idx) {
    return GetBuffer(buffer_idx);
  }
  //! Resets the buffer manager so the file can be scanned again from the top
  //! (e.g., a recursive CTE rescan)
  virtual void ResetBufferManager() = 0;

  //! unique_ptr to the file handle, gets stolen after sniffing
  std::unique_ptr<CSVFileHandle> file_handle;
  std::shared_ptr<MappedRowSource> mapped;

  //! Whether buffer byte ranges follow deterministically from the file size
  bool HasKnownBufferRanges() const {
    return file_handle->HasKnownBufferRanges();
  }
  //! For files with known buffer ranges, the number of buffers in the file
  idx_t KnownBufferCount() const;
  //! For files with known buffer range, the actual size of a given buffer
  idx_t KnownBufferSize(const idx_t buffer_idx) const;

  //! Returns the buffer size set for this CSV buffer manager
  idx_t GetBufferSize() const { return buffer_size; }

  std::string GetFilePath() const { return file.path; }

  bool AnyBufferUnpinned() const;

  ClientContext& context;
  bool sniffing = false;
  const bool per_file_single_threaded;

 protected:
  //! The file this Buffer Manager refers to
  const OpenFileInfo file;
  //! The cached buffers
  irs::TrackedVector<std::shared_ptr<CSVBuffer>> cached_buffers;
  //! The size of the buffer, if the csv file has a smaller size than this, we
  //! will use that instead to malloc less
  idx_t buffer_size;
  //! Because the buffer manager can be accessed in Parallel we need a mutex.
  absl::Mutex main_mutex;
};

}  // namespace duckdb
