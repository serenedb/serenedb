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

#include <map>
#include <utility>

#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/formats/arrow/ipc/buffer_stream_reader.hpp"
#include "server/formats/arrow/ipc/file_stream_reader.hpp"
#include "server/formats/rows/stream.hpp"

namespace duckdb {
namespace ext_arrow {

ArrowIPCStreamFactory::ArrowIPCStreamFactory(Allocator& allocator_p)
  : allocator(allocator_p) {}

std::unique_ptr<ArrowArrayStreamWrapper> ArrowIPCStreamFactory::ProduceStream(
  ArrowStreamParameters& parameters) {
  if (!reader) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("IpcStreamReader was not initialized or was already moved"));
  }

  const auto column_indexes = ProjectedColumnIndexes(parameters);
  if (!column_indexes.empty()) {
    reader->SetColumnProjection(column_indexes);
  }

  auto out = std::make_unique<ArrowArrayStreamWrapper>();
  IpcArrayStream(std::move(reader)).ToArrayStream(&out->arrow_array_stream);
  return out;
}

void ArrowIPCStreamFactory::GetSchema(ArrowSchema& schema) {
  ArrowSchemaWrapper wrapper;
  GetFileSchema(wrapper);
  // Hand the copy over to the caller
  schema = wrapper.arrow_schema;
  wrapper.arrow_schema.release = nullptr;
}

std::vector<idx_t> ArrowIPCStreamFactory::ProjectedColumnIndexes(
  const ArrowStreamParameters& parameters) {
  std::vector<idx_t> column_indexes;
  if (parameters.projected_columns.columns.empty()) {
    return column_indexes;
  }
  // Arrow field names may repeat, so take the bound indexes in output position
  // order
  const auto& filter_to_col = parameters.projected_columns.filter_to_col;
  const std::map<idx_t, idx_t> ordered(filter_to_col.begin(),
                                       filter_to_col.end());
  irs::containers::ReserveMore(column_indexes, ordered.size());
  for (const auto& entry : ordered) {
    column_indexes.push_back(entry.second);
  }
  return column_indexes;
}

void ArrowIPCStreamFactory::GetFileSchema(ArrowSchemaWrapper& schema) const {
  if (!reader) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("IpcStreamReader is no longer valid"));
  }

  ArrowSchemaCopy(*(reader->GetBaseSchema()), *(&schema.arrow_schema));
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

}  // namespace ext_arrow
}  // namespace duckdb
