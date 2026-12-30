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

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "server/formats/csv/reader/buffer_manager.hpp"

namespace duckdb {

//! Buffer manager for sequential sources (pipes, compressed or non-utf-8 files)
class CSVSequentialBufferManager : public CSVBufferManager {
 public:
  CSVSequentialBufferManager(ClientContext& context,
                             const CSVReaderOptions& options,
                             const OpenFileInfo& file,
                             bool per_file_single_threaded,
                             std::unique_ptr<CSVFileHandle> file_handle);

  std::shared_ptr<CSVBufferHandle> GetBuffer(const idx_t buffer_idx) override;
  void ResetBuffer(const idx_t buffer_idx) override;
  bool Done() const override { return done; }
  optional_idx KnownEnd() override;
  idx_t ReadInOrder(char* data, idx_t count, idx_t offset) override;
  std::shared_ptr<CSVBufferHandle> CachedBuffer(
    const idx_t buffer_idx) override;
  void ResetBufferManager() override;

 private:
  void Initialize();
  void MarkDone(const CSVBuffer& last);
  //! Releases the chain's own pin on the predecessor of an accessed buffer
  void UnpinPrevious(const idx_t pos);
  std::shared_ptr<CSVBufferHandle> PinCached(const idx_t pos);
  void Recycle(std::shared_ptr<CSVBuffer>& buffer);
  void ResetFrom(idx_t buffer_idx);

  static constexpr idx_t SKIP_BYTES = idx_t(1) << 16;

  absl::Mutex read_lock;
  std::shared_ptr<CSVBuffer> spare;
  optional_idx direct_position;

  //! The last buffer it was accessed
  std::shared_ptr<CSVBuffer> last_buffer;
  idx_t global_csv_pos = 0;
  //! If this buffer manager is done (i.e., no more buffers to read beyond the
  //! ones that were cached
  bool done = false;
  bool is_pipe;
  optional_idx known_end;
  irs::TrackedFlatHashSet<idx_t> reset_when_possible;
};

}  // namespace duckdb
