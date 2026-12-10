////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <cstdint>
#include <functional>
#include <iresearch/storage/statistics/base_statistics.hpp>
#include <iresearch/storage/statistics/distinct_statistics.hpp>
#include <memory>
#include <span>
#include <utility>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/formats/column/column_writer.hpp"
#include "iresearch/formats/column/internal/gather_arms.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/tracked.hpp"

namespace duckdb {

class DatabaseInstance;

}  // namespace duckdb
namespace irs {

duckdb::BaseStatistics ChunkStatistics(const duckdb::LogicalType& type,
                                       const duckdb::Vector& data,
                                       duckdb::idx_t count);

class HotChunkStats final {
 public:
  explicit HotChunkStats(TrackedAllocator<> alloc)
    : _buffers{DuckAllocator(alloc)}, _full{alloc}, _full_distinct{alloc} {}

  duckdb::BaseStatistics Get(const duckdb::LogicalType& type,
                             const WriteChunk& chunk);
  void Seed(const WriteChunk& chunk, const duckdb::BaseStatistics& stats);
  void MergeDistinct(DistinctStats mode, const WriteChunk& chunk,
                     duckdb::DistinctStatistics& out);

 private:
  duckdb::Allocator _buffers;
  containers::NodeHashMap<
    const void*, duckdb::BaseStatistics, absl::Hash<const void*>,
    std::equal_to<const void*>,
    TrackedAllocator<std::pair<const void* const, duckdb::BaseStatistics>>>
    _full;
  containers::NodeHashMap<
    const void*, duckdb::DistinctStatistics, absl::Hash<const void*>,
    std::equal_to<const void*>,
    TrackedAllocator<std::pair<const void* const, duckdb::DistinctStatistics>>>
    _full_distinct;
  duckdb::Vector _hashes{duckdb::LogicalType::HASH, nullptr};
};

struct HotColumnPart {
  const ColumnReader* column;
  uint64_t rows;
};

class HotColumnReader final : public ColumnReader {
 public:
  static Owned Make(duckdb::DatabaseInstance& db, StagedColumn&& column,
                    HotChunkStats* stats, ArenaAllocator& arena);

  static Owned Concat(duckdb::DatabaseInstance& db, field_id id,
                      const duckdb::LogicalType& type, DistinctStats distinct,
                      std::span<const HotColumnPart> parts,
                      ArenaAllocator& arena);

  HotColumnReader(ArenaAllocator& arena, field_id id, duckdb::LogicalType type,
                  BlockMetas&& blocks, containers::Fixed<WriteChunk> chunks,
                  Children&& children);

  size_t Bytes() const noexcept;

  bool FetchPoint(PointReader& reader, uint64_t row, duckdb::Vector& out,
                  duckdb::idx_t out_offset) const final;

  bool ValidPoint(PointReader& reader, uint64_t row,
                  duckdb::Vector& scratch) const final;

  uint64_t RowGroupEnd(uint64_t row) const noexcept final;

  uint64_t GatherCursor(const ScanState& s) const noexcept final {
    return s.st.offset_in_column;
  }

  duckdb::idx_t Scan(ScanState& s, duckdb::Vector& result,
                     duckdb::idx_t count) const final;

  duckdb::idx_t ScanCount(ScanState& s, duckdb::Vector& result,
                          duckdb::idx_t count,
                          duckdb::idx_t result_offset) const final;

  void Skip(ScanState& s, duckdb::idx_t count) const final {
    s.st.offset_in_column += count;
  }

  duckdb::idx_t GatherFilter(ScanState& s, uint64_t anchor, duckdb::idx_t span,
                             duckdb::SelectionVector& sel,
                             duckdb::idx_t sel_count,
                             const duckdb::TableFilter& filter,
                             duckdb::TableFilterState& filter_state,
                             NullCheckKind null_check,
                             duckdb::Vector& scratch) const final;

  IRS_COLUMN_READER_GATHER_SCATTER
  IRS_COLUMN_READER_GATHER_DENSE

 protected:
  void NewOutputVector(ScanState&) const final {}

 private:
  static ArenaUniquePtr<HotColumnReader> Build(duckdb::DatabaseInstance& db,
                                               StagedColumn&& column,
                                               HotChunkStats* stats,
                                               ArenaAllocator& arena);

  size_t ChunkOf(uint64_t row) const noexcept;
  void CopyRows(uint64_t row, duckdb::idx_t count, duckdb::Vector& out,
                duckdb::idx_t out_offset, bool share_strings) const;
  void AdoptDistinct(
    TrackedUniquePtr<duckdb::DistinctStatistics> distinct) noexcept {
    _owned_distinct = std::move(distinct);
    _distinct = _owned_distinct.get();
  }

  BlockMetas _blocks;
  containers::Fixed<WriteChunk> _chunks;
  std::span<const uint64_t> _starts;
  TrackedUniquePtr<duckdb::DistinctStatistics> _owned_distinct;
};

}  // namespace irs
