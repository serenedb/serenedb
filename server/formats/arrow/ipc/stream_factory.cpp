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

#include "server/formats/arrow/ipc/stream_factory.hpp"

#include <utility>

#include "iresearch/runtime/runtime.hpp"
#include "server/formats/arrow/ipc/buffer_stream_reader.hpp"
#include "server/formats/arrow/ipc/file_stream_reader.hpp"
#include "server/formats/arrow/schema_util.hpp"
#include "server/formats/rows/stream.hpp"

namespace duckdb::ext_arrow {

std::unique_ptr<ArrowArrayStreamWrapper> ArrowIPCStreamFactory::ProduceStream(
  std::span<const idx_t> columns) {
  if (!reader) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("IpcStreamReader was not initialized or was already moved"));
  }

  if (!columns.empty()) {
    reader->SetColumnProjection(columns);
  }

  auto out = std::make_unique<ArrowArrayStreamWrapper>();
  IpcArrayStream(std::move(reader)).ToArrayStream(&out->arrow_array_stream);
  return out;
}

void ArrowIPCStreamFactory::GetSchema(ArrowSchema& schema) {
  if (!reader) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("IpcStreamReader is no longer valid"));
  }
  ArrowSchemaCopy(*reader->GetBaseSchema(), schema);
}

BufferIPCStreamFactory::BufferIPCStreamFactory(
  ClientContext& context, const std::vector<ArrowIPCBuffer>& buffers_p)
  : ArrowIPCStreamFactory(BufferAllocator::Get(context)), buffers(buffers_p) {}

void BufferIPCStreamFactory::InitReader() {
  if (reader) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("ArrowArrayStream or IpcStreamReader already initialized"));
  }
  reader = std::make_unique<IPCBufferStreamReader>(buffers, allocator);
}

FileIPCStreamFactory::FileIPCStreamFactory(ClientContext& context,
                                           OpenFileInfo file)
  : ArrowIPCStreamFactory(BufferAllocator::Get(context)),
    fs(FileSystem::GetFileSystem(context)),
    scheduler(irs::Runtime::Get().Scheduler()),
    context(context),
    file(std::move(file)) {
  auto stream = FindRowStream(context, this->file.path);
  if (stream && stream->Viewable()) {
    host = std::move(stream);
  }
}

void FileIPCStreamFactory::InitReader() {
  if (reader) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("ArrowArrayStream or IpcStreamReader already initialized"));
  }
  reader = OpenReader();
}

std::unique_ptr<IPCFileStreamReader> FileIPCStreamFactory::OpenReader() const {
  FileOpenFlags flags = FileOpenFlags::FILE_FLAGS_READ;
  flags.SetCachingMode(CachingMode::CACHE_REMOTE_ONLY);
  std::unique_ptr<FileHandle> handle = fs.OpenFile(file, flags);
  return std::make_unique<IPCFileStreamReader>(fs, std::move(handle), allocator,
                                               &scheduler, rows, host, context);
}

}  // namespace duckdb::ext_arrow
