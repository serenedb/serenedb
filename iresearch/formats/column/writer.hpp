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

#include <absl/functional/function_ref.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/formats/column/codecs/row_collector.hpp"
#include "iresearch/formats/column/list_ingest.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/formats/column/row_group_parts.hpp"
#include "iresearch/formats/column/write_context.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/merge/memory.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/distinct.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/encoding/piece_pool.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"
#include "iresearch/vector/cache.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs {

class ColWriter;

void UpdateDistinct(duckdb::DistinctStatistics& distinct, DistinctStats mode,
                    const duckdb::Vector& values, duckdb::idx_t count,
                    duckdb::Vector& hashes);

struct StagedColumn {
  field_id id;
  duckdb::LogicalType type;
  std::vector<WriteChunk> chunks;
  DistinctStats distinct = DistinctStats::None;
};

struct ColumnWriterOptions {
  bool skip_validity = false;
  uint32_t row_group_size = duckdb::DEFAULT_ROW_GROUP_SIZE;
  Compression compression;
  DistinctStats distinct = DistinctStats::None;

  bool operator==(const ColumnWriterOptions&) const = default;
};

struct ColumnWriteState {
  duckdb::LogicalType type;
  std::unique_ptr<encoding::PiecePool> pieces;
  std::vector<ColumnWriteState> children;
};

struct PlacedPart {
  std::vector<ColumnBlockMeta>* blocks;
  size_t block;
  const PartPlace* place;
};

struct CopiedPart {
  const duckdb::InputFile* file;
  uint64_t from;
  uint64_t to;
};

struct CopiedSource {
  const duckdb::InputFile* file;
  uint64_t from;
  std::vector<ColumnBlockMeta>* blocks;
  size_t block;
};

struct WrittenColumn {
  std::unique_ptr<ColumnMeta> meta;
  std::vector<PlacedPart> placed;
  std::vector<CopiedPart> copied;
  std::vector<CopiedSource> sources;
};

uint64_t CopyBytes(ReadContext& source, uint64_t offset, uint64_t size,
                   ColFileWriter& out);

class ColumnSource final {
 public:
  ColumnSource(const ColumnReader& column, ReadContext& ctx,
               uint64_t end) noexcept
    : _column{&column}, _ctx{&ctx}, _end{end} {}

  const ColumnReader& Column() const noexcept { return *_column; }
  ReadContext& Context() const noexcept { return *_ctx; }

  void Reset(const ColumnReader& column, ReadContext& ctx,
             uint64_t end) noexcept {
    SDB_ASSERT(column.Type() == _column->Type());
    _column = &column;
    _ctx = &ctx;
    _end = end;
    _scan.reset();
    _row_group = 0;
    _row_group_start = 0;
    _next_ahead = 0;
    _ahead_end = 0;
    _pools.clear();
  }

  void SetEnd(uint64_t end) noexcept { _end = end; }

  ColumnReader::ScanState& ScanAt(uint64_t row);
  duckdb::Vector& Batch();

  uint64_t RowGroupStart(uint64_t row);
  size_t RowGroup() const noexcept { return _row_group; }
  void ReadAhead();

  template<typename Copy>
  uint64_t CopiedPool(uint64_t offset, Copy&& copy) {
    const auto [pool, fresh] = _pools.try_emplace(offset);
    if (fresh) {
      pool->second = copy();
    }
    return pool->second;
  }

 private:
  const ColumnReader* _column;
  ReadContext* _ctx;
  uint64_t _end;
  std::optional<ColumnReader::ScanState> _scan;
  std::optional<ColumnReader::VectorScratch> _batch;
  size_t _row_group = 0;
  uint64_t _row_group_start = 0;
  size_t _next_ahead = 0;
  size_t _ahead_end = 0;
  containers::FlatHashMap<uint64_t, uint64_t> _pools;
};

class StagingBudget {
 public:
  StagingBudget() = default;
  StagingBudget(MergeMemory& memory, std::atomic_uint64_t& row_bytes,
                uint64_t admitted) noexcept
    : _memory{&memory}, _row_bytes{&row_bytes}, _admitted{admitted} {}

  [[nodiscard]] bool Grow(uint64_t staged_bytes, uint64_t chunks);

  void Sealed(uint64_t staged_bytes, uint64_t rows) noexcept;

 private:
  MergeMemory* _memory = nullptr;
  std::atomic_uint64_t* _row_bytes = nullptr;
  uint64_t _admitted = 0;
  uint64_t _extra = 0;
};

class ColumnWriter final {
 public:
  ColumnWriter(ColWriter& owner, field_id id, duckdb::LogicalType type,
               const ColumnWriterOptions& options, bool deferred,
               uint64_t first_row);

  ColumnWriter(const ColumnWriter&) = delete;
  ColumnWriter& operator=(const ColumnWriter&) = delete;

  void Append(const duckdb::Vector& vec, duckdb::idx_t count);

  void Append(uint64_t start_row, const duckdb::Vector& vec,
              duckdb::idx_t count);

  void AppendText(uint64_t row, const duckdb::string_t& text);

  void PadNullsTo(uint64_t target_row);

  uint64_t NextRow() const noexcept { return _row_start + _staged_rows; }

  std::span<const WriteChunk> Staged() const noexcept {
    return {_staged.data(), _staged_chunks};
  }

  void Reorder(std::span<const uint32_t> new2old);

  [[nodiscard]] bool CopyRows(uint64_t start_row, ColumnSource& source,
                              uint64_t first, uint64_t count,
                              absl::FunctionRef<bool()> progress);

  static bool Copies(const ColumnReader& column,
                     const duckdb::LogicalType& type,
                     const ColumnWriterOptions& options);

  static bool CopiesCheaply(const ColumnReader& column, uint64_t first,
                            uint64_t rows);

  std::vector<WriteChunk> Snapshot(uint64_t rows) const;
  size_t StagedBytes() const noexcept;

  void SetBudget(const StagingBudget& budget) noexcept { _budget = budget; }

  void Finish();

  void SetDistinct(std::shared_ptr<duckdb::DistinctStatistics> distinct);

  field_id Id() const noexcept { return _id; }
  const duckdb::LogicalType& Type() const noexcept { return _type; }
  const ColumnWriterOptions& Options() const noexcept { return _options; }
  const ColumnMeta& Meta() const noexcept { return *_column.meta; }
  WrittenColumn Take() noexcept { return std::move(_column); }

 private:
  template<typename Fill>
  void Stage(uint64_t count, Fill&& fill);
  void AppendList(const duckdb::Vector& vec, duckdb::idx_t count);
  void AppendStruct(const duckdb::Vector& vec, duckdb::idx_t count);
  void Collect(const duckdb::Vector& vec, duckdb::idx_t count);
  WriteChunk& OpenChunk();
  void CloseChunk(WriteChunk& chunk);
  bool IngestsList() const noexcept {
    return !_ingest.empty() &&
           _type.InternalType() == duckdb::PhysicalType::LIST;
  }

  void CopyBlock(const ColumnBlockMeta& block, ColumnSource& source,
                 std::vector<ColumnBlockMeta>& sink);
  void CopyRowGroup(const ColumnMeta& from, size_t group, bool skip_validity,
                    ColumnSource& source, ColumnMeta& to);
  bool DecodeRows(ColumnSource& source, uint64_t first, uint64_t count,
                  absl::FunctionRef<bool()> progress);

  void SealRowGroup(bool whole = true);
  void SealCollected(bool whole);
  void SealStaged(const WriteRows& rows, bool whole);
  void OpenRowGroup() noexcept;
  void Deliver(uint64_t row);

  struct PoolUse {
    encoding::PiecePool* pool;
    std::vector<ColumnBlockMeta>* blocks;
    size_t block;
  };

  void WritePool(encoding::PiecePool& pool);
  void WritePools(ColumnWriteState& state);

  void WritePart(const duckdb::LogicalType& type, const WriteRows& rows,
                 ColumnWriteState& state, std::vector<ColumnBlockMeta>& sink,
                 bool has_sum = false);
  void WriteCollected(const duckdb::LogicalType& type,
                      codecs::RowCollector& collector, uint64_t rows,
                      ColumnWriteState& state,
                      std::vector<ColumnBlockMeta>& sink);
  ColumnBlockMeta& PutPart(const duckdb::LogicalType& type,
                           codecs::WrittenPart written, uint64_t rows,
                           const encoding::Buffer& bytes,
                           const ColumnWriteState& state,
                           std::vector<ColumnBlockMeta>& sink);

  void SealValidity(const WriteRows& rows, std::vector<ColumnBlockMeta>& sink);

  void Claim(ColumnMeta& meta, const duckdb::LogicalType& type) const;

  void SealNestedValidity(const WriteRows& rows, bool skip_validity,
                          size_t child_count, ColumnMeta& meta,
                          ColumnWriteState& state);

  void SealStruct(const duckdb::LogicalType& type, const WriteRows& rows,
                  bool skip_validity, ColumnMeta& meta, ColumnWriteState& state,
                  std::span<const std::unique_ptr<ListIngest>> ingest);

  void SealArray(const duckdb::LogicalType& type, const WriteRows& rows,
                 bool skip_validity, ColumnMeta& meta, ColumnWriteState& state);

  void SealList(const duckdb::LogicalType& type, const WriteRows& rows,
                bool skip_validity, ColumnMeta& meta, ColumnWriteState& state);

  void SealListParts(const duckdb::LogicalType& type, const WriteRows& rows,
                     bool skip_validity, ListIngest& ingest, ColumnMeta& meta,
                     ColumnWriteState& state);

  void SealVariant(const duckdb::LogicalType& type, const WriteRows& rows,
                   bool skip_validity, ColumnMeta& meta,
                   ColumnWriteState& state);

  void SealColumn(const duckdb::LogicalType& type, const WriteRows& rows,
                  bool skip_validity, ColumnMeta& meta, ColumnWriteState& state,
                  std::span<const std::unique_ptr<ListIngest>> ingest = {});

  WriteContext& WriteCtx() const noexcept;
  Compression ForStorage() const noexcept;

  ColWriter* _owner;
  field_id _id;
  duckdb::LogicalType _type;
  ColumnWriterOptions _options;
  bool _deferred = false;
  std::unique_ptr<codecs::RowCollector> _collector;
  std::vector<WriteChunk> _staged;
  std::vector<duckdb::VectorCache> _staged_caches;
  std::unique_ptr<duckdb::Vector> _null_pad;
  std::unique_ptr<duckdb::Vector> _one_text;
  duckdb::idx_t _staged_chunks = 0;
  uint64_t _staged_rows = 0;
  uint64_t _full_chunk_bytes = 0;
  uint64_t _row_start = 0;
  uint64_t _rg_rows = 0;
  StagingBudget _budget;
  duckdb::Vector _distinct_hashes{duckdb::LogicalType::HASH, nullptr};
  int64_t _variant_min_shred_size = -1;
  duckdb::LogicalType _force_variant_shredding;
  std::vector<std::unique_ptr<ListIngest>> _ingest;
  std::vector<duckdb::UnifiedVectorFormat> _field_rows;
  WrittenColumn _column;
  containers::FlatHashMap<const void*, uint64_t> _sinks;
  uint64_t _row_group = 0;
  uint64_t _related_rows = 0;
  ColumnWriteState _state;
  std::vector<PoolUse> _pool_uses;
};

}  // namespace irs
