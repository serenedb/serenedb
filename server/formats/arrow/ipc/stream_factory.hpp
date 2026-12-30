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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/formats/arrow/ipc/array_stream.hpp"
#include "server/formats/arrow/scan.hpp"
#include "server/formats/arrow/scanner/scan_arrow_ipc.hpp"
#include "server/formats/arrow/wrapper.hpp"

namespace duckdb {

class MappedRowSource;
class RowSource;

namespace ext_arrow {

class IPCFileStreamReader;

//! The scan factory arrow_scan takes as bind input: it produces the schema and
//! the array stream of an IPC stream through its reader
class ArrowIPCStreamFactory : public ArrowScanFactory {
 public:
  ~ArrowIPCStreamFactory() override = default;
  explicit ArrowIPCStreamFactory(Allocator& allocator_p)
    : allocator(allocator_p) {}

  //! The schema of the arrow object, as a fresh copy the caller releases
  void GetSchema(ArrowSchema& schema) override;
  //! Called once when initializing Scan States, moves the reader into the
  //! stream
  std::unique_ptr<ArrowArrayStreamWrapper> ProduceStream(
    ArrowStreamParameters& parameters) override;
  //! The projected top level columns in output order, empty when nothing is
  //! projected
  static std::vector<idx_t> ProjectedColumnIndexes(
    const ArrowStreamParameters& parameters);

  //! Get the schema of the arrow object
  void GetFileSchema(ArrowSchemaWrapper& schema) const;

  //! Opens the file, wraps it in the ArrowIpcInputStream, and wraps it in
  //! the ArrowArrayStream reader.
  virtual void InitReader() {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("ArrowIPCStreamFactory::InitReader not implemented"));
  }

  Allocator& allocator;
  std::unique_ptr<IPCStreamReader> reader;
};

class BufferIPCStreamFactory final : public ArrowIPCStreamFactory {
 public:
  explicit BufferIPCStreamFactory(
    ClientContext& context, const irs::TrackedVector<ArrowIPCBuffer>& buffers);
  void InitReader() override;

  irs::TrackedVector<ArrowIPCBuffer> buffers;
};

class FileIPCStreamFactory final : public ArrowIPCStreamFactory {
 public:
  //! The file info from the glob keeps its size, so opening it needs no request
  FileIPCStreamFactory(ClientContext& context, OpenFileInfo file);
  void InitReader() override;
  //! Opens another reader with its own handle, for a scan that keeps its own
  //! position
  std::unique_ptr<IPCFileStreamReader> OpenReader() const;

  FileSystem& fs;
  TaskScheduler& scheduler;
  QueryContext context;
  OpenFileInfo file;
  std::shared_ptr<MappedRowSource> rows;
  std::shared_ptr<RowSource> host;
};

}  // namespace ext_arrow
}  // namespace duckdb
