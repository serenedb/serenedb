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

#include "server/formats/csv/reader/sequential_buffer_manager.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/formats/csv/reader/buffer.hpp"

namespace duckdb {

CSVSequentialBufferManager::CSVSequentialBufferManager(
  ClientContext& context_p, const CSVReaderOptions& options,
  const OpenFileInfo& file_p, bool per_file_single_threaded_p,
  std::unique_ptr<CSVFileHandle> file_handle_p)
  : CSVBufferManager(context_p, options, file_p, per_file_single_threaded_p,
                     std::move(file_handle_p)) {
  is_pipe = file_handle->IsPipe();
  Initialize();
}

void CSVSequentialBufferManager::Initialize() {
  if (cached_buffers.empty()) {
    last_buffer = nullptr;
  }
}

std::shared_ptr<CSVBufferHandle> CSVSequentialBufferManager::GetBuffer(
  const idx_t pos) {
  {
    absl::MutexLock parallel_lock(main_mutex);
    if (pos < cached_buffers.size() && cached_buffers[pos]) {
      std::shared_ptr<CSVBufferHandle> pinned;
      if (cached_buffers[pos]->TryPin(pinned)) {
        UnpinPrevious(pos);
        return pinned;
      }
    }
  }
  absl::MutexLock read_guard(read_lock);
  while (true) {
    std::shared_ptr<CSVBuffer> previous;
    std::shared_ptr<CSVBuffer> recycled;
    {
      absl::MutexLock parallel_lock(main_mutex);
      if (pos == 0 && done && cached_buffers.empty()) {
        if (is_pipe) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG(
              "Recursive CTEs are not allowed when using piped csv files"));
        }
        done = false;
        file_handle->Reset();
        Initialize();
      }
      if (pos < cached_buffers.size()) {
        return PinCached(pos);
      }
      if (done) {
        return nullptr;
      }
      previous = last_buffer;
      if (previous && !previous->IsCSVFileLastBuffer()) {
        recycled = std::move(spare);
      }
    }
    std::shared_ptr<CSVBuffer> next;
    if (!previous) {
      next = std::make_shared<CSVBuffer>(context, buffer_size, *file_handle,
                                         global_csv_pos);
    } else if (!previous->IsCSVFileLastBuffer()) {
      next = previous->Next(*file_handle, buffer_size, std::move(recycled));
    }
    absl::MutexLock parallel_lock(main_mutex);
    if (next) {
      last_buffer = next;
      cached_buffers.emplace_back(std::move(next));
      if (cached_buffers.size() == 2 && reset_when_possible.erase(0)) {
        ResetFrom(0);
      }
    } else {
      previous->last_buffer = true;
      MarkDone(*previous);
    }
  }
}

std::shared_ptr<CSVBufferHandle> CSVSequentialBufferManager::CachedBuffer(
  const idx_t pos) {
  absl::MutexLock parallel_lock(main_mutex);
  if (pos >= cached_buffers.size() || !cached_buffers[pos]) {
    return nullptr;
  }
  return PinCached(pos);
}

std::shared_ptr<CSVBufferHandle> CSVSequentialBufferManager::PinCached(
  const idx_t pos) {
  UnpinPrevious(pos);
  return cached_buffers[pos]->Pin(*file_handle);
}

idx_t CSVSequentialBufferManager::ReadInOrder(char* data, idx_t count,
                                              idx_t offset) {
  idx_t read = ReadBuffered(data, count, offset, true);
  if (read == count) {
    return read;
  }
  absl::MutexLock read_guard(read_lock);
  const idx_t target = offset + read;
  idx_t position;
  {
    absl::MutexLock parallel_lock(main_mutex);
    if (last_buffer && last_buffer->IsCSVFileLastBuffer()) {
      MarkDone(*last_buffer);
    }
    if (!direct_position.IsValid()) {
      direct_position = last_buffer ? last_buffer->GlobalEnd() : global_csv_pos;
    }
    position = direct_position.GetIndex();
    if (target < position) {
      file_handle->Reset();
      position = 0;
      done = false;
    } else if (done) {
      return read;
    }
  }
  data_t skipped[SKIP_BYTES];
  while (read < count) {
    const bool skipping = position < target;
    const idx_t got =
      skipping ? file_handle->Read(
                   skipped, std::min<idx_t>(SKIP_BYTES, target - position))
               : file_handle->Read(data + read, count - read);
    if (got == 0) {
      absl::MutexLock parallel_lock(main_mutex);
      done = true;
      known_end = position;
      break;
    }
    if (!skipping) {
      read += got;
    }
    position += got;
  }
  direct_position = position;
  return read;
}

void CSVSequentialBufferManager::MarkDone(const CSVBuffer& last) {
  done = true;
  known_end = last.GlobalEnd();
}

optional_idx CSVSequentialBufferManager::KnownEnd() {
  absl::MutexLock parallel_lock(main_mutex);
  return known_end;
}

void CSVSequentialBufferManager::UnpinPrevious(const idx_t pos) {
  if (pos != 0 &&
      (sniffing || file_handle->CanSeek() || per_file_single_threaded)) {
    // We don't need to unpin the buffers here if we are not sniffing since we
    // control it per-thread on the scan
    if (cached_buffers[pos - 1]) {
      cached_buffers[pos - 1]->Unpin();
    }
  }
}

void CSVSequentialBufferManager::ResetBuffer(const idx_t buffer_idx) {
  absl::MutexLock parallel_lock(main_mutex);
  if (buffer_idx >= cached_buffers.size()) {
    // Nothing to reset
    return;
  }
  D_ASSERT(cached_buffers[buffer_idx]);
  if (buffer_idx == 0 && cached_buffers.size() > 1) {
    ResetFrom(0);
    return;
  }
  // We only reset if previous one was also already reset
  if (buffer_idx == 0 || cached_buffers[buffer_idx - 1]) {
    reset_when_possible.insert(buffer_idx);
    return;
  }
  if (cached_buffers[buffer_idx]->last_buffer) {
    // We clear the whole shebang
    cached_buffers.clear();
    reset_when_possible.clear();
    return;
  }
  ResetFrom(buffer_idx);
}

void CSVSequentialBufferManager::ResetFrom(idx_t buffer_idx) {
  Recycle(cached_buffers[buffer_idx]);
  for (idx_t cur_buffer = buffer_idx + 1; reset_when_possible.erase(cur_buffer);
       cur_buffer++) {
    Recycle(cached_buffers[cur_buffer]);
  }
}

void CSVSequentialBufferManager::Recycle(std::shared_ptr<CSVBuffer>& buffer) {
  if (!spare && buffer.use_count() == 1 && buffer->Reusable()) {
    spare = std::move(buffer);
  }
  buffer.reset();
}

bool CSVSequentialBufferManager::Done() const { return done; }

void CSVSequentialBufferManager::ResetBufferManager() {
  if (!file_handle->IsPipe()) {
    // If this is not a pipe we reset the buffer manager and restart it when
    // doing the actual scan
    cached_buffers.clear();
    reset_when_possible.clear();
    file_handle->Reset();
    last_buffer = nullptr;
    done = false;
    known_end = optional_idx();
    global_csv_pos = 0;
    Initialize();
  }
}

}  // namespace duckdb
