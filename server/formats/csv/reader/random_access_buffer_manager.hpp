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

#include "server/formats/csv/reader/buffer_manager.hpp"

namespace duckdb {

//! Random-access buffer manager for files with known buffer byte ranges: any
//! buffer can be materialized independently through a positional read, in any
//! order
class CSVRandomAccessBufferManager : public CSVBufferManager {
 public:
  CSVRandomAccessBufferManager(ClientContext& context,
                               const CSVReaderOptions& options,
                               const OpenFileInfo& file,
                               bool per_file_single_threaded,
                               std::unique_ptr<CSVFileHandle> file_handle);

  std::shared_ptr<CSVBufferHandle> GetBuffer(const idx_t buffer_idx) override;
  void ResetBuffer(const idx_t buffer_idx) override;
  bool Done() const override;
  void ResetBufferManager() override;

 private:
  void Initialize() { cached_buffers.resize(KnownBufferCount()); }
  std::shared_ptr<CSVBufferHandle> MappedBuffer(idx_t buffer_idx) const;
};

}  // namespace duckdb
