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

#include "server/formats/arrow/ipc/array_stream.hpp"
#include "server/formats/arrow/ipc/file_stream_reader.hpp"
#include "server/formats/arrow/scan.hpp"
#include "server/formats/arrow/wrapper.hpp"
#include "server/formats/rows/input.hpp"

namespace duckdb::ext_arrow {

//! The scan factory arrow_scan takes as bind input: it produces the schema and
//! the array stream of an IPC stream through its reader
class FileIPCStreamFactory final : public ArrowScanFactory {
 public:
  //! The file info from the glob keeps its size, so opening it needs no request
  FileIPCStreamFactory(ClientContext& context, OpenFileInfo file);

  //! The schema of the arrow object, as a fresh copy the caller releases
  void GetSchema(ArrowSchema& schema) final;
  //! Called once when initializing Scan States, moves the reader into the
  //! stream
  std::unique_ptr<ArrowArrayStreamWrapper> ProduceStream(
    std::span<const idx_t> columns) final;
  //! Opens another reader with its own handle, for a scan that keeps its own
  //! position
  std::unique_ptr<IPCFileStreamReader> OpenReader() const;

  Allocator& allocator;
  FileSystem& fs;
  TaskScheduler& scheduler;
  QueryContext context;
  OpenFileInfo file;
  std::shared_ptr<MappedRowSource> rows;
  std::shared_ptr<RowSource> host;
  std::unique_ptr<IPCFileStreamReader> reader;
};

}  // namespace duckdb::ext_arrow
