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

#include <array>
#include <cstdint>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/storage/statistics/base_statistics.hpp>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/formats/column/internal/gather_arms.hpp"
#include "iresearch/index/document_mask.hpp"
#include "iresearch/utils/parallel_for.hpp"

namespace irs {

class ColumnPatch final {
 public:
  static constexpr uint32_t kChunkShift = 11;
  static constexpr uint64_t kChunkRows = uint64_t{1} << kChunkShift;
  static constexpr uint32_t kGroupShift = 6;
  static constexpr size_t kGroupChunks = size_t{1} << kGroupShift;

  struct Chunk {
    Chunk(const duckdb::LogicalType& type, duckdb::idx_t capacity);

    std::vector<uint16_t> offsets;
    duckdb::Vector values;
    duckdb::BaseStatistics stats;
    uint64_t bytes = 0;
  };

  struct Group {
    explicit Group(const duckdb::LogicalType& type);

    std::array<std::shared_ptr<const Chunk>, kGroupChunks> chunks;
    duckdb::BaseStatistics stats;
  };

  struct Entries {
    std::vector<uint64_t> rows;
    duckdb::Vector values;
  };

  explicit ColumnPatch(duckdb::LogicalType type);

  static bool Patchable(const duckdb::LogicalType& type) noexcept;

  static std::shared_ptr<const ColumnPatch> Merge(
    const ColumnPatch* base, const duckdb::LogicalType& type,
    std::span<const uint64_t> rows, const duckdb::Vector& values);
  static std::shared_ptr<const ColumnPatch> Merge(const ColumnPatch* base,
                                                  const ColumnPatch& added,
                                                  Parallel parallel = Serial);

  const duckdb::LogicalType& Type() const noexcept { return _type; }
  uint64_t Count() const noexcept { return _count; }
  uint64_t Bytes() const noexcept { return _bytes; }
  const duckdb::BaseStatistics& Stats() const noexcept { return _stats; }

  Entries EntriesSince(const ColumnPatch* since) const;

  const Chunk* FindChunk(uint64_t chunk) const noexcept;
  bool Overlaps(uint64_t first, uint64_t last) const noexcept;
  void MergeStats(uint64_t first, uint64_t last,
                  duckdb::BaseStatistics& stats) const;

  template<typename Visit>
  void ForEach(uint64_t first, uint64_t last, const Visit& visit) const;

  template<typename Visit>
  void ForEachChunk(const Visit& visit) const {
    for (const auto& [group_id, group] : _groups) {
      for (size_t c = 0; c < kGroupChunks; ++c) {
        if (const auto& chunk = group->chunks[c]) {
          visit((group_id << (kChunkShift + kGroupShift)) +
                  (uint64_t{c} << kChunkShift),
                *chunk);
        }
      }
    }
  }

  bool SameRows(const ColumnPatch& other) const noexcept;
  void AddRows(DocumentMaskBuilder& docs) const;

  class Builder {
   public:
    explicit Builder(duckdb::LogicalType type);

    void Add(std::span<const uint64_t> rows, const duckdb::Vector& values);
    std::shared_ptr<const ColumnPatch> Finish() &&;

   private:
    struct Building {
      uint64_t id = 0;
      std::array<std::shared_ptr<Chunk>, kGroupChunks> chunks;
    };

    Building& GroupOf(uint64_t id);

    duckdb::LogicalType _type;
    std::vector<Building> _groups;
  };

 private:
  duckdb::LogicalType _type;
  std::vector<std::pair<uint64_t, std::shared_ptr<const Group>>> _groups;
  uint64_t _count = 0;
  uint64_t _bytes = 0;
  duckdb::BaseStatistics _stats;
};

struct FieldPatch {
  field_id field = 0;
  std::shared_ptr<const ColumnPatch> patch;
};

class NullColumnReader final : public ColumnReader {
 public:
  NullColumnReader(duckdb::DatabaseInstance& db, field_id id,
                   const duckdb::LogicalType& type, uint64_t rows);

  uint64_t RowGroupEnd(uint64_t) const noexcept final { return _row_count; }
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
  duckdb::idx_t CountFilter(ScanState& s, uint64_t anchor, uint64_t count,
                            duckdb::SelectionVector& sel,
                            const duckdb::TableFilter& filter,
                            duckdb::TableFilterState& filter_state,
                            duckdb::Vector& scratch) const final {
    return CountWindows(s, anchor, count, sel, filter, filter_state, scratch);
  }
  bool FetchPoint(PointReader& reader, uint64_t row, duckdb::Vector& out,
                  duckdb::idx_t out_offset) const final;
  bool ValidPoint(PointReader&, uint64_t, duckdb::Vector&) const final {
    return false;
  }

  IRS_COLUMN_READER_GATHER_SCATTER
  IRS_COLUMN_READER_GATHER_DENSE

 protected:
  void NewOutputVector(ScanState&) const final {}

 private:
  NullColumnReader(field_id id, const duckdb::LogicalType& type,
                   std::vector<ColumnBlockMeta> blocks);

  std::vector<ColumnBlockMeta> _blocks;
};

class PatchedColumnReader final : public ColumnReader {
 public:
  PatchedColumnReader(const ColumnReader& base,
                      std::shared_ptr<const ColumnPatch> patch);
  PatchedColumnReader(std::unique_ptr<const ColumnReader> base,
                      std::shared_ptr<const ColumnPatch> patch);

  uint64_t RowGroupEnd(uint64_t row) const noexcept final {
    return _patch_base->RowGroupEnd(row);
  }
  using ColumnReader::InitScan;
  ScanState InitScan(std::shared_ptr<ReadContext> ctx) const final {
    return _patch_base->InitScan(std::move(ctx));
  }
  uint64_t GatherCursor(const ScanState& s) const noexcept final {
    return _patch_base->GatherCursor(s);
  }

  duckdb::idx_t Scan(ScanState& s, duckdb::Vector& result,
                     duckdb::idx_t count) const final;
  duckdb::idx_t ScanCount(ScanState& s, duckdb::Vector& result,
                          duckdb::idx_t count,
                          duckdb::idx_t result_offset) const final;
  void Skip(ScanState& s, duckdb::idx_t count) const final {
    _patch_base->Skip(s, count);
  }
  void GatherScatter(ScanState& s, uint64_t anchor,
                     const duckdb::SelectionVector& sel, duckdb::idx_t hits,
                     duckdb::Vector& out, duckdb::idx_t at) const final;
  void GatherDense(ScanState& s, uint64_t anchor,
                   const duckdb::SelectionVector& sel, duckdb::idx_t hits,
                   duckdb::idx_t span, duckdb::Vector& out) const final;
  duckdb::idx_t GatherFilter(ScanState& s, uint64_t anchor, duckdb::idx_t span,
                             duckdb::SelectionVector& sel,
                             duckdb::idx_t sel_count,
                             const duckdb::TableFilter& filter,
                             duckdb::TableFilterState& filter_state,
                             NullCheckKind null_check,
                             duckdb::Vector& scratch) const final;
  duckdb::idx_t CountFilter(ScanState& s, uint64_t anchor, uint64_t count,
                            duckdb::SelectionVector& sel,
                            const duckdb::TableFilter& filter,
                            duckdb::TableFilterState& filter_state,
                            duckdb::Vector& scratch) const final {
    return CountWindows(s, anchor, count, sel, filter, filter_state, scratch);
  }
  bool FetchPoint(PointReader& reader, uint64_t row, duckdb::Vector& out,
                  duckdb::idx_t out_offset) const final;
  bool ValidPoint(PointReader& reader, uint64_t row,
                  duckdb::Vector& scratch) const final;

 private:
  PatchedColumnReader(const ColumnReader& base,
                      std::vector<ColumnBlockMeta> blocks,
                      std::shared_ptr<const ColumnPatch> patch);

  void ApplySelected(uint64_t anchor, const duckdb::SelectionVector& sel,
                     duckdb::idx_t hits, duckdb::Vector& out,
                     duckdb::idx_t at) const;

  std::vector<ColumnBlockMeta> _blocks;
  std::unique_ptr<const ColumnReader> _owned;
  std::shared_ptr<const ColumnPatch> _patch;
};

}  // namespace irs
