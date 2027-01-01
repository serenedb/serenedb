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

#include "iresearch/io/buffer/block_handle.hpp"
#include "iresearch/io/buffer/block_manager.hpp"
#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/utils/constants.hpp"
#include "server/formats/csv/reader/file_handle.hpp"

namespace duckdb {

class CSVBufferHandle {
 public:
  CSVBufferHandle(BufferHandle handle_p, idx_t actual_size_p,
                  idx_t requested_size_p, const bool is_final_buffer_p,
                  idx_t buffer_index_p)
    : handle(std::move(handle_p)),
      actual_size(actual_size_p),
      requested_size(requested_size_p),
      is_last_buffer(is_final_buffer_p),
      buffer_idx(buffer_index_p),
      data(const_char_ptr_cast(handle.Ptr())) {}
  CSVBufferHandle(std::shared_ptr<void> keep_p, const char* data_p,
                  idx_t actual_size_p, idx_t requested_size_p,
                  const bool is_final_buffer_p, idx_t buffer_index_p)
    : actual_size(actual_size_p),
      requested_size(requested_size_p),
      is_last_buffer(is_final_buffer_p),
      buffer_idx(buffer_index_p),
      keep(std::move(keep_p)),
      data(data_p) {}
  CSVBufferHandle()
    : actual_size(0), requested_size(0), is_last_buffer(false), buffer_idx(0) {}
  ~CSVBufferHandle() = default;
  //! Handle created during allocation
  BufferHandle handle;
  const idx_t actual_size;
  const idx_t requested_size;
  const bool is_last_buffer;
  const idx_t buffer_idx;
  const char* Ptr() const { return data; }

 private:
  std::shared_ptr<void> keep;
  const char* data = nullptr;
};

//! CSV Buffers are parts of a decompressed CSV File.
//! For a decompressed file of 100Mb. With our Buffer size set to 32Mb, we would
//! generate 4 buffers. One for the first 32Mb, second and third for the other
//! 32Mb, and the last one with 4 Mb These buffers are actually used for
//! sniffing and parsing!
class CSVBuffer {
 public:
  //! Constructor for Initial Buffer
  CSVBuffer(ClientContext& context, idx_t buffer_size_p,
            CSVFileHandle& file_handle,
            const idx_t& global_csv_current_position);

  //! Constructor for `Next()` Buffers
  CSVBuffer(CSVFileHandle& file_handle, ClientContext& context,
            idx_t buffer_size, idx_t global_csv_current_position,
            idx_t buffer_idx, std::shared_ptr<CSVBuffer> recycled);

  //! Constructor for random-access buffers with known byte ranges
  CSVBuffer(ClientContext& context, idx_t requested_size_p, idx_t actual_size,
            idx_t global_csv_start_p, idx_t buffer_idx_p, bool last_buffer_p)
    : last_buffer(last_buffer_p),
      random_access(true),
      context(context),
      actual_buffer_size(actual_size),
      requested_size(requested_size_p),
      global_csv_start(global_csv_start_p),
      buffer_idx(buffer_idx_p) {}

  //! Creates a new buffer with the next part of the CSV File
  std::shared_ptr<CSVBuffer> Next(CSVFileHandle& file_handle, idx_t buffer_size,
                                  std::shared_ptr<CSVBuffer> recycled) const;

  //! Allocates the buffer and fills it sequentially from the file handle's
  //! current position
  void Load(CSVFileHandle& file_handle,
            const std::shared_ptr<CSVBuffer>& recycled);
  bool Reusable() const {
    return handle.IsValid() && block && block->GetMemory().GetReaders() == 1;
  }

  //! Allocates the buffer and fills it with a random-access read of its known
  //! byte range
  void LoadRandomAccess(CSVFileHandle& file_handle, bool parallel);

  //! Gets the buffer actual size
  idx_t GetBufferSize() const { return actual_buffer_size; }
  idx_t GlobalEnd() const { return global_csv_start + actual_buffer_size; }

  //! If this buffer is the last buffer of the CSV File
  bool IsCSVFileLastBuffer() const { return last_buffer; }

  BufferHandle AllocateBuffer(idx_t buffer_size);
  void Adopt(BufferHandle loaded);

  std::shared_ptr<CSVBufferHandle> Pin(CSVFileHandle& file_handle,
                                       bool parallel = false);
  //! Pins the buffer only if it is in memory and no load is in flight; never
  //! performs I/O and never blocks
  bool TryPin(std::shared_ptr<CSVBufferHandle>& pinned);
  //! Wrapper for unpin
  void Unpin();
  const char* Ptr() const { return const_char_ptr_cast(handle.Ptr()); }
  bool Pinned() const { return handle.IsValid(); }
  //! Whether the underlying block is loaded in memory
  bool IsInMemory() const { return block && !block->GetMemory().IsUnloaded(); }

  //! By default, we use CSV_BUFFER_SIZE to allocate each buffer
  static constexpr idx_t ROWS_PER_BUFFER = 16;

  bool last_buffer = false;

 private:
  std::shared_ptr<CSVBufferHandle> CreatePin();

 private:
  //! If this is a random access buffer
  bool random_access = false;
  ClientContext& context;
  //! Serializes loading and pinning of this buffer, so concurrent loads read
  //! the byte range only once
  absl::Mutex load_lock;
  //! Actual size can be smaller than the buffer size in case we allocate it too
  //! optimistically.
  idx_t actual_buffer_size;
  idx_t requested_size;
  //! Global position from the CSV File where this buffer starts
  idx_t global_csv_start = 0;
  //! Buffer Index, used as a batch index for insertion-order preservation
  idx_t buffer_idx = 0;
  //! -------- Allocated Block ---------//
  //! Block created in allocation
  std::shared_ptr<BlockHandle> block;
  BufferHandle handle;
};

}  // namespace duckdb
