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

#include "iresearch/formats/column/codecs/registry.hpp"
#include "iresearch/formats/column/codecs/tuning.hpp"
#include "iresearch/formats/column/list_ingest.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/formats/column/write_context.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/merge/memory.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/types/geometry_type.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/distinct.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"
#include "iresearch/vector/cache.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs {

class ColWriter;

void MoveBlocksToRowGroup(ColumnMeta& meta);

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
  duckdb::CompressionType compression =
    duckdb::CompressionType::COMPRESSION_AUTO;
  DistinctStats distinct = DistinctStats::None;
  ColCodecParams codec_params;

  bool operator==(const ColumnWriterOptions&) const = default;
};

enum class ShapeForm : uint8_t {
  Undecided,
  Blobs,
  Numbers,
};

struct ColumnWriteState {
  codecs::ColumnTuning tuning;
  ShapeForm shape_form = ShapeForm::Undecided;
  uint64_t list_running = 0;
  uint64_t list_distinct = 0;
  std::vector<ColumnWriteState> children;
};

class BlockReadAhead {
 public:
  BlockReadAhead(const ReadContext& source,
                 std::span<const ColumnBlockMeta> blocks) noexcept
    : _file{source.File()}, _blocks{blocks} {}

  void At(size_t block);

 private:
  static constexpr uint64_t kWindow = duckdb::ExternalFileCache::MAX_READ_AHEAD;

  const duckdb::InputFile* _file;
  std::span<const ColumnBlockMeta> _blocks;
  size_t _next = 0;
  size_t _end = 0;
};

class ColumnSource final {
 public:
  ColumnSource(const ColumnReader& column, ReadContext& ctx) noexcept
    : _column{&column}, _ctx{&ctx} {}

  const ColumnReader& Column() const noexcept { return *_column; }
  ReadContext& Context() const noexcept { return *_ctx; }

  void Reset(const ColumnReader& column, ReadContext& ctx) noexcept {
    SDB_ASSERT(column.Type() == _column->Type());
    _column = &column;
    _ctx = &ctx;
    _scan.reset();
  }

  ColumnReader::ScanState& ScanAt(uint64_t row);
  duckdb::Vector& Batch();

 private:
  const ColumnReader* _column;
  ReadContext* _ctx;
  std::optional<ColumnReader::ScanState> _scan;
  std::optional<ColumnReader::VectorScratch> _batch;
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

  template<typename Fill>
  void PushInStaging(uint64_t row, Fill&& fill) {
    SDB_ASSERT(_ingest.empty());
    PadNullsTo(row);
    auto& back = OpenChunk(_staged_type);
    fill(back.data, back.count);
    ++back.count;
    if (back.count == duckdb::idx_t{STANDARD_VECTOR_SIZE}) {
      CloseChunk(back);
    }
    duckdb::FlatVector::SetSize(back.data, back.count);
    ++_staged_rows;
    if (!_deferred && _staged_rows == _rg_rows) {
      SealRowGroup();
    }
  }

  void PadNullsTo(uint64_t target_row);

  uint64_t NextRow() const noexcept { return _row_start + _staged_rows; }

  std::span<const WriteChunk> Staged() const noexcept {
    return {_staged.data(), _staged_chunks};
  }

  void Reorder(std::span<const uint32_t> new2old);

  [[nodiscard]] bool CopyRows(uint64_t start_row, ColumnSource& source,
                              uint64_t first, uint64_t count,
                              absl::FunctionRef<bool()> progress);

  static bool CopiesBlocks(const ColumnReader& column,
                           const duckdb::LogicalType& type,
                           const ColumnWriterOptions& options);

  std::vector<WriteChunk> Snapshot(uint64_t rows) const;
  size_t StagedBytes() const noexcept;

  void SetBudget(const StagingBudget& budget) noexcept { _budget = budget; }

  void Finish() { SealRowGroup(); }

  void SetDistinct(std::shared_ptr<duckdb::DistinctStatistics> distinct);

  field_id Id() const noexcept { return _id; }
  const duckdb::LogicalType& Type() const noexcept { return _type; }
  const ColumnWriterOptions& Options() const noexcept { return _options; }
  const ColumnMeta& Meta() const noexcept { return _meta; }
  ColumnMeta TakeMeta() noexcept { return std::move(_meta); }

 private:
  template<typename Fill>
  void Stage(const duckdb::LogicalType& type, uint64_t count, Fill&& fill);
  void AppendValues(const duckdb::Vector& vec, duckdb::idx_t count);
  void AppendShapes(const duckdb::Vector& vec, duckdb::idx_t count);
  void AppendList(const duckdb::Vector& vec, duckdb::idx_t count);
  void AppendStruct(const duckdb::Vector& vec, duckdb::idx_t count);
  WriteChunk& OpenChunk(const duckdb::LogicalType& type);
  WriteChunk& NextChunk(const duckdb::LogicalType& type);
  void WidenOpenChunk(const duckdb::LogicalType& type);
  void CloseChunk(WriteChunk& chunk);
  bool IngestsList() const noexcept {
    return !_ingest.empty() &&
           _type.InternalType() == duckdb::PhysicalType::LIST;
  }

  duckdb::CompressionType ForcedMethod() const;
  duckdb::CompressionType ForcedCodec() const;
  bool ValidityCopyable(const ColumnReader& column, uint64_t first,
                        uint64_t end) const noexcept;
  void CopyBlock(const ColumnBlockMeta& block, ReadContext& source,
                 std::vector<ColumnBlockMeta>& sink);
  bool CopyBlocks(std::span<const ColumnBlockMeta> blocks, ReadContext& source,
                  std::vector<ColumnBlockMeta>& sink,
                  absl::FunctionRef<bool()> progress);
  void CopyValidity(const ColumnReader& column, ReadContext& source,
                    uint64_t first, uint64_t end,
                    std::vector<ColumnBlockMeta>& sink);
  bool CopyColumn(const ColumnMeta& from, ColumnMeta& to, ReadContext& source,
                  absl::FunctionRef<bool()> progress);
  bool CopyRowGroup(const RowGroupMeta& from, ReadContext& source,
                    absl::FunctionRef<bool()> progress);
  bool CopyStored(ColumnSource& from, const ColumnReader& column, uint64_t base,
                  uint64_t first, uint64_t count,
                  absl::FunctionRef<bool()> progress);
  bool DecodeRows(ColumnSource& source, uint64_t first, uint64_t count,
                  absl::FunctionRef<bool()> progress);

  void SealRowGroup();
  void SealStaged(const WriteRows& rows);
  void OpenRowGroup() noexcept;

  bool Compress(const duckdb::LogicalType& type, const WriteRows& rows,
                duckdb::CompressionType method, codecs::ColumnTuning& tuning,
                std::vector<ColumnBlockMeta>& sink, bool has_sum = false);

  bool Enabled(duckdb::CompressionType method,
               const duckdb::LogicalType& type) const noexcept;

  void CompressPlain(const duckdb::LogicalType& type,
                     duckdb::CompressionType codec, const WriteRows& rows,
                     std::vector<ColumnBlockMeta>& sink);

  void SealValidity(const WriteRows& rows, std::vector<ColumnBlockMeta>& sink);

  void Claim(ColumnMeta& meta, const duckdb::LogicalType& type) const;

  void SealNestedValidity(const WriteRows& rows, bool skip_validity,
                          size_t child_count, ColumnMeta& meta,
                          ColumnWriteState& state);

  void SealStruct(const duckdb::LogicalType& type, const WriteRows& rows,
                  bool skip_validity, bool skip_field_validity,
                  ColumnMeta& meta, ColumnWriteState& state,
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

  ColumnMeta& PlainRows(ColumnMeta& meta, uint64_t rows) const;

  void SealGeometry(const duckdb::LogicalType& type, const WriteRows& rows,
                    bool skip_validity, ColumnMeta& meta,
                    ColumnWriteState& state);

  void SealPlain(const duckdb::LogicalType& type, const WriteRows& rows,
                 bool skip_validity, ColumnMeta& meta, ColumnWriteState& state);

  void SealColumn(const duckdb::LogicalType& type, const WriteRows& rows,
                  bool skip_validity, ColumnMeta& meta, ColumnWriteState& state,
                  std::span<const std::unique_ptr<ListIngest>> ingest = {});

  WriteContext& WriteCtx() const noexcept;

  ColWriter* _owner;
  field_id _id;
  duckdb::LogicalType _type;
  duckdb::LogicalType _staged_type;
  ColumnWriterOptions _options;
  duckdb::CompressionType _method = duckdb::CompressionType::COMPRESSION_AUTO;
  duckdb::CompressionType _global_method =
    duckdb::CompressionType::COMPRESSION_AUTO;
  bool _deferred = false;
  codecs::CodecSet _disabled;
  std::vector<WriteChunk> _staged;
  std::vector<duckdb::VectorCache> _staged_caches;
  std::unique_ptr<duckdb::Vector> _null_pad;
  duckdb::idx_t _staged_chunks = 0;
  uint64_t _staged_rows = 0;
  uint64_t _full_chunk_bytes = 0;
  uint64_t _staged_vertices = 0;
  duckdb::GeometryLayout _staged_layout;
  uint64_t _row_start = 0;
  uint64_t _rg_rows = 0;
  const ReadContext* _shared_source = nullptr;
  uint64_t _shared_from = 0;
  uint64_t _shared_to = 0;
  StagingBudget _budget;
  duckdb::Vector _distinct_hashes{duckdb::LogicalType::HASH, nullptr};
  duckdb::LogicalType _force_variant_shredding;
  std::vector<std::unique_ptr<ListIngest>> _ingest;
  std::vector<duckdb::UnifiedVectorFormat> _field_rows;
  ColumnMeta _meta;
  ColumnWriteState _state;
};

}  // namespace irs
