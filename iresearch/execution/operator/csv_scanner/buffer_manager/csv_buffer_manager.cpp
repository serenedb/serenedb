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

#include "iresearch/execution/operator/csv_scanner/csv_buffer_manager.hpp"

#include "iresearch/execution/operator/csv_scanner/csv_buffer.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_random_access_buffer_manager.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_sequential_buffer_manager.hpp"
#include "iresearch/formats/row_input.hpp"
#include "iresearch/function/table/read_csv.hpp"

namespace duckdb {

static idx_t ReadBufferSize(ClientContext& context,
                            const CSVReaderOptions& options,
                            const OpenFileInfo& file,
                            const CSVFileHandle& handle) {
  const idx_t size = options.buffer_size_option.GetValue();
  if (!RowInput::HostStream(context, handle, file.path,
                            options.encoding == "utf-8")) {
    return size;
  }
  return std::max(std::min(size, RowInput::HOST_STREAM_BYTES),
                  options.maximum_line_size.GetValue());
}

CSVBufferManager::CSVBufferManager(ClientContext& context_p,
                                   const CSVReaderOptions& options,
                                   const OpenFileInfo& file_p,
                                   bool per_file_single_threaded_p,
                                   std::unique_ptr<CSVFileHandle> file_handle_p)
  : file_handle(std::move(file_handle_p)),
    context(context_p),
    per_file_single_threaded(per_file_single_threaded_p),
    file(file_p),
    buffer_size(ReadBufferSize(context_p, options, file_p, *file_handle)) {
  D_ASSERT(file_handle);
}

std::shared_ptr<CSVBufferManager> CSVBufferManager::Open(
  ClientContext& context, const CSVReaderOptions& options,
  const OpenFileInfo& file, bool per_file_single_threaded,
  std::unique_ptr<CSVFileHandle> file_handle) {
  D_ASSERT(!file.path.empty());
  if (!file_handle) {
    file_handle = ReadCSV::OpenCSV(file, options, context);
  }
  if (file_handle->HasKnownBufferRanges()) {
    auto manager = std::make_shared<CSVRandomAccessBufferManager>(
      context, options, file, per_file_single_threaded, std::move(file_handle));
    manager->mapped =
      MappedRowSource::Open(context, manager->file_handle->Handle(), file.path,
                            manager->file_handle->FileSize());
    if (manager->mapped) {
      manager->cached_buffers.clear();
    }
    return manager;
  }
  return std::make_shared<CSVSequentialBufferManager>(
    context, options, file, per_file_single_threaded, std::move(file_handle));
}

bool CSVBufferManager::HasKnownBufferRanges() const {
  return file_handle->HasKnownBufferRanges();
}

idx_t CSVBufferManager::KnownBufferCount() const {
  D_ASSERT(HasKnownBufferRanges());
  const idx_t file_size = file_handle->FileSize();
  if (file_size == 0) {
    // an empty file still materializes a single empty buffer
    return 1;
  }
  return (file_size + buffer_size - 1) / buffer_size;
}

idx_t CSVBufferManager::KnownBufferSize(const idx_t buffer_idx) const {
  D_ASSERT(HasKnownBufferRanges() && buffer_idx < KnownBufferCount());
  const idx_t file_size = file_handle->FileSize();
  const idx_t buffer_start = buffer_idx * buffer_size;
  return std::min<idx_t>(buffer_size, file_size - buffer_start);
}

idx_t CSVBufferManager::GetBufferSize() const { return buffer_size; }

idx_t CSVBufferManager::ReadBuffered(char* data, idx_t count, idx_t offset,
                                     bool cached_only) {
  idx_t read = 0;
  while (read < count) {
    const idx_t position = offset + read;
    const idx_t index = position / buffer_size;
    auto handle = cached_only ? CachedBuffer(index) : GetBuffer(index);
    const idx_t within = position % buffer_size;
    if (!handle || within >= handle->actual_size) {
      break;
    }
    const idx_t piece = std::min(count - read, handle->actual_size - within);
    memcpy(data + read, handle->Ptr() + within, piece);
    read += piece;
  }
  return read;
}

std::string CSVBufferManager::GetFilePath() const { return file.path; }

bool CSVBufferManager::AnyBufferUnpinned() const {
  for (auto& buffer : cached_buffers) {
    if (!buffer->Pinned()) {
      return true;
    }
  }
  return false;
}

}  // namespace duckdb
