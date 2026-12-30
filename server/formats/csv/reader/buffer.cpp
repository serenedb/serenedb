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

#include "server/formats/csv/reader/buffer.hpp"

#include <mutex>

#include "iresearch/io/files/concurrent_read.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/formats/rows/remote.hpp"

namespace duckdb {
namespace {

constexpr idx_t LOAD_PIECE = 1 << 20;
constexpr idx_t LOAD_ALIGNMENT = 1 << 12;

}  // namespace

CSVBuffer::CSVBuffer(ClientContext& context, idx_t buffer_size_p,
                     CSVFileHandle& file_handle,
                     const idx_t& global_csv_current_position)
  : context(context), requested_size(buffer_size_p) {
  global_csv_start = global_csv_current_position;
  Load(file_handle, nullptr);
}

CSVBuffer::CSVBuffer(CSVFileHandle& file_handle, ClientContext& context,
                     idx_t buffer_size, idx_t global_csv_current_position,
                     idx_t buffer_idx_p, std::shared_ptr<CSVBuffer> recycled)
  : context(context),
    requested_size(buffer_size),
    global_csv_start(global_csv_current_position),
    buffer_idx(buffer_idx_p) {
  Load(file_handle, std::move(recycled));
}

CSVBuffer::CSVBuffer(ClientContext& context, idx_t requested_size_p,
                     idx_t actual_size, idx_t global_csv_start_p,
                     idx_t buffer_idx_p, bool last_buffer_p)
  : last_buffer(last_buffer_p),
    random_access(true),
    context(context),
    actual_buffer_size(actual_size),
    requested_size(requested_size_p),
    global_csv_start(global_csv_start_p),
    buffer_idx(buffer_idx_p) {}

void CSVBuffer::Load(CSVFileHandle& file_handle,
                     const std::shared_ptr<CSVBuffer>& recycled) {
  if (recycled && recycled->requested_size >= requested_size &&
      recycled->Reusable()) {
    handle = std::move(recycled->handle);
    block = std::move(recycled->block);
  } else {
    Adopt(AllocateBuffer(requested_size));
  }
  auto buffer = char_ptr_cast(handle.GetDataMutable());
  actual_buffer_size = file_handle.Read(buffer, requested_size);
  while (actual_buffer_size < requested_size &&
         !file_handle.FinishedReading()) {
    // We keep reading until this block is full
    actual_buffer_size += file_handle.Read(&buffer[actual_buffer_size],
                                           requested_size - actual_buffer_size);
  }
  handle.GetMemory().SetUsedSize(actual_buffer_size);
  last_buffer = file_handle.FinishedReading();
}

std::shared_ptr<CSVBuffer> CSVBuffer::Next(
  CSVFileHandle& file_handle, idx_t buffer_size,
  std::shared_ptr<CSVBuffer> recycled) const {
  auto next_csv_buffer = std::make_shared<CSVBuffer>(
    file_handle, context, buffer_size, global_csv_start + actual_buffer_size,
    buffer_idx + 1, std::move(recycled));
  if (next_csv_buffer->GetBufferSize() == 0) {
    // We are done reading
    return nullptr;
  }
  return next_csv_buffer;
}

BufferHandle CSVBuffer::AllocateBuffer(idx_t buffer_size) {
  auto& buffer_manager = BufferManager::GetBufferManager(context);
  return buffer_manager.Allocate(
    MemoryTag::CSV_READER,
    std::max<idx_t>(buffer_manager.GetBlockSize(), buffer_size), random_access);
}

void CSVBuffer::Adopt(BufferHandle loaded) {
  handle = std::move(loaded);
  block = handle.GetBlockHandle();
}

idx_t CSVBuffer::GetBufferSize() const { return actual_buffer_size; }

void CSVBuffer::LoadRandomAccess(CSVFileHandle& file_handle, bool parallel) {
  D_ASSERT(random_access);
  auto loaded = AllocateBuffer(actual_buffer_size);
  const auto data = loaded.GetDataMutable();
  const idx_t pieces = parallel
                         ? std::min<idx_t>(TaskScheduler::QueryThreads(context),
                                           actual_buffer_size / LOAD_PIECE)
                         : 1;
  if (pieces <= 1) {
    if (actual_buffer_size > 0) {
      file_handle.ReadAt(data, actual_buffer_size, global_csv_start);
    }
  } else {
    const idx_t piece = AlignValue<idx_t, LOAD_ALIGNMENT>(
      (actual_buffer_size + pieces - 1) / pieces);
    std::vector<FileRead> reads;
    for (idx_t begin = 0; begin < actual_buffer_size; begin += piece) {
      reads.push_back(FileRead{data + begin,
                               std::min(piece, actual_buffer_size - begin),
                               global_csv_start + begin});
    }
    ReadConcurrently(irs::Runtime::Get().Scheduler(), file_handle.Handle(),
                     reads, context);
  }
  loaded.GetMemory().SetUsedSize(actual_buffer_size);
  Adopt(std::move(loaded));
}

std::shared_ptr<CSVBufferHandle> CSVBuffer::Pin(CSVFileHandle& file_handle,
                                                bool parallel) {
  absl::MutexLock guard(load_lock);
  if (random_access && !IsInMemory()) {
    block = nullptr;
    LoadRandomAccess(file_handle, parallel);
  }
  return CreatePin();
}

bool CSVBuffer::TryPin(std::shared_ptr<CSVBufferHandle>& pinned) {
  std::unique_lock<absl::Mutex> guard(load_lock);
  if (!guard.owns_lock() || !IsInMemory()) {
    return false;
  }
  pinned = CreatePin();
  return true;
}

std::shared_ptr<CSVBufferHandle> CSVBuffer::CreatePin() {
  auto& buffer_manager = BufferManager::GetBufferManager(context);
  auto pinned = std::make_shared<CSVBufferHandle>(
    buffer_manager.Pin(block), actual_buffer_size, requested_size, last_buffer,
    buffer_idx);
  if (random_access) {
    // Random-access buffers can always be re-read
    Unpin();
  }
  return pinned;
}

void CSVBuffer::Unpin() {
  if (handle.IsValid()) {
    handle.Destroy();
  }
}

bool CSVBuffer::IsCSVFileLastBuffer() const { return last_buffer; }

}  // namespace duckdb
