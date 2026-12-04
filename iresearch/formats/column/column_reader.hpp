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

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <duckdb/common/allocator.hpp>
#include <duckdb/common/enums/scan_vector_type.hpp>
#include <duckdb/common/serializer/serialization_traits.hpp>
#include <duckdb/common/types/vector.hpp>
#include <duckdb/common/types/vector_cache.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/storage/statistics/base_statistics.hpp>
#include <duckdb/storage/statistics/distinct_statistics.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/memory_arena.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

struct BlockWindow {
  size_t block = 0;
  duckdb::idx_t begin = 0;
  duckdb::idx_t end = 0;
};

enum class NullCheckKind : uint8_t {
  None,
  IsNull,
  IsNotNull,
};

struct IotaRange {
  using contiguous_range_tag = void;
  uint64_t start;
  uint64_t count;
  constexpr size_t size() const noexcept { return static_cast<size_t>(count); }
  constexpr uint64_t operator[](size_t i) const noexcept { return start + i; }
};

template<typename Rows>
inline size_t ConsecutiveRunLength(const Rows& rows, size_t i) noexcept {
  SDB_ASSERT(i < rows.size());
  if constexpr (requires { typename Rows::contiguous_range_tag; }) {
    return rows.size() - i;
  }
  size_t run = 1;
  while (i + run < rows.size() &&
         static_cast<uint64_t>(rows[i + run]) ==
           static_cast<uint64_t>(rows[i + run - 1]) + 1) {
    ++run;
  }
  return run;
}

struct ColumnBlockMeta {
  duckdb::BaseStatistics statistics;
  uint64_t tuple_count = 0;
  uint64_t file_offset = 0;
  uint64_t byte_size = 0;
  const codecs::Codec* codec = nullptr;
  uint64_t shared_offset = 0;
  uint64_t shared_size = 0;
};

template<typename T, typename Make>
std::span<T> MakeArray(MemoryArena& arena, size_t count, Make&& make) {
  if (count == 0) {
    return {};
  }
  auto& items = *arena.Make<containers::Fixed<T>>(
    arena, count, std::piecewise_construct,
    [&](size_t i) { return std::tuple<T>{make(i)}; });
  return {items.data(), items.size()};
}

struct ColumnMeta;

struct VariantRgMeta {
  uint64_t row_count = 0;
  ColumnMeta* unshredded = nullptr;
  ColumnMeta* shredded = nullptr;
};

struct ColumnMeta {
  field_id id = 0;
  duckdb::LogicalType type;
  std::span<ColumnBlockMeta> data;
  std::span<ColumnBlockMeta> validity;
  std::span<ColumnMeta> children;
  std::span<const VariantRgMeta> variant_rgs;
  duckdb::shared_ptr<duckdb::DistinctStatistics> distinct;
  uint8_t compression_level = 0;
};

void SerializeColumnMeta(duckdb::BinarySerializer& s, const ColumnMeta& meta);
ColumnMeta DeserializeColumnMeta(duckdb::BinaryDeserializer& d,
                                 MemoryArena& arena, MemoryArena& data_arena);
std::span<ColumnMeta> DeserializeColumnMetas(
  duckdb::BinaryDeserializer& d, duckdb::field_id_t id, const char* tag,
  MemoryArena& arena, MemoryArena& data_arena,
  absl::FunctionRef<void(const ColumnMeta&)> check);

inline constexpr ArenaChunks kBlockChunks{.first = 512};

class BlockArenas {
 public:
  explicit BlockArenas(LocalBudget& budget) noexcept
    : _arenas{MemoryArena{budget, kBlockChunks},
              MemoryArena{budget, kBlockChunks}} {}

  static uint8_t Bit(uint8_t index) noexcept {
    return static_cast<uint8_t>(1U << index);
  }

  uint8_t ActiveIndex() const noexcept { return _active; }
  MemoryArena& Active() noexcept { return At(_active); }

  MemoryArena& At(uint8_t index) noexcept {
    _used = static_cast<uint8_t>(_used | Bit(index));
    return _arenas[index];
  }

  MemoryArena& NextBlock() noexcept {
    _shared = static_cast<uint8_t>(_shared | (_used & Bit(_active)));
    return Active();
  }

  bool Shared(uint8_t index) const noexcept {
    return (_shared & Bit(index)) != 0;
  }

  bool Stale(uint8_t held) const noexcept {
    return (_used & ~held) != 0 || held == Bit(_active);
  }

  void Drop(uint8_t held) noexcept {
    for (uint8_t i = 0; i != _arenas.size(); ++i) {
      if ((_used & ~held & Bit(i)) != 0) {
        _arenas[i].Release();
        _used = static_cast<uint8_t>(_used & ~Bit(i));
        _shared = static_cast<uint8_t>(_shared & ~Bit(i));
      }
    }
    if (held == Bit(_active)) {
      _active = static_cast<uint8_t>(_active ^ 1U);
    }
  }

 private:
  std::array<MemoryArena, 2> _arenas;
  uint8_t _active = 0;
  uint8_t _used = 0;
  uint8_t _shared = 0;
};

struct ScanMemory;

class ColumnReader {
 public:
  struct VectorScratch {
    explicit VectorScratch(const duckdb::LogicalType& type,
                           duckdb::idx_t capacity = STANDARD_VECTOR_SIZE);
    VectorScratch(const VectorScratch&) = delete;
    VectorScratch(VectorScratch&&) = delete;

    duckdb::Vector& Reset() {
      cache.ResetFromCache(vector);
      return vector;
    }

    duckdb::VectorCache cache;
    duckdb::Vector vector;
  };

  struct ScanState {
    struct Fetch {
      codecs::ColumnSegment* segment = nullptr;
      codecs::ColumnFetchState* state = nullptr;
    };

    ScanState();
    explicit ScanState(std::shared_ptr<ReadContext> context);
    ScanState(ScanState&&) noexcept;
    ScanState& operator=(ScanState&&) noexcept;
    ~ScanState();

    std::shared_ptr<ReadContext> ctx;
    std::unique_ptr<ScanMemory> memory;
    codecs::ColumnScanState st;
    BlockWindow window{};
    codecs::ColumnSegment* segment = nullptr;
    std::span<ScanState> child_states;
    size_t opened_block = std::numeric_limits<size_t>::max();
    size_t advised_end = 0;
    duckdb::SelectionVector sel;
    duckdb::SelectionVector piece;
    duckdb::SelectionVector window_sel;
    Fetch fetch;
    BlockWindow fetch_window{};
    uint8_t segment_arena = 0;
    uint8_t fetch_arena = 0;
  };

  struct SubColumn {
    const ColumnReader& column;
    size_t index = 0;
    uint64_t first_row = 0;
  };

  ColumnReader(MemoryArena& arena, field_id id, duckdb::LogicalType type,
               std::span<const ColumnBlockMeta> segments,
               const ColumnReader* validity,
               std::span<const ColumnReader* const> children);
  virtual ~ColumnReader() = default;

  static const ColumnReader* Make(ColumnMeta&& meta, uint64_t file_id,
                                  MemoryArena& arena);

  field_id Id() const noexcept { return _id; }
  const duckdb::LogicalType& Type() const noexcept { return _type; }
  uint64_t RowCount() const noexcept { return _row_count; }
  bool InMemory() const noexcept { return _in_memory; }
  const ColumnReader* PatchBase() const noexcept { return _patch_base; }
  bool Patched() const noexcept { return _patch_base != nullptr; }
  bool HasValidity() const noexcept { return _validity_view != nullptr; }
  const ColumnReader* Validity() const noexcept { return _validity_view; }
  std::span<const ColumnBlockMeta> DataBlocks() const noexcept {
    return _segments;
  }
  uint64_t DataBlockFirstRow(size_t block) const noexcept {
    SDB_ASSERT(block < _offsets.size());
    return _offsets[block];
  }
  const duckdb::DistinctStatistics* Distinct() const noexcept {
    return _distinct.get();
  }
  uint8_t CompressionLevel() const noexcept { return _compression_level; }
  bool PointReadsDecodeFrames() const noexcept { return _frame_point_reads; }
  uint64_t FileId() const noexcept { return _file_id; }

  const duckdb::BaseStatistics& MergedStatistics() const noexcept {
    return *_stats;
  }

  const ColumnReader* Child() const noexcept {
    return (_type.id() == duckdb::LogicalTypeId::ARRAY ||
            _type.id() == duckdb::LogicalTypeId::LIST ||
            _type.id() == duckdb::LogicalTypeId::MAP) &&
               !_children.empty()
             ? _children.front()
             : nullptr;
  }
  uint64_t ArraySize() const noexcept { return _array_size; }

  size_t StructFieldCount() const noexcept {
    return duckdb::StructType::IsStruct(_type) ? _children.size() : 0;
  }
  const ColumnReader& StructField(size_t i) const noexcept {
    SDB_ASSERT(i < _children.size());
    return *_children[i];
  }

  template<typename Visitor>
  void VisitSubColumns(Visitor&& visit) const {
    if (_validity_view) {
      visit(SubColumn{.column = *_validity_view});
    }
    for (size_t i = 0; i != _children.size(); ++i) {
      visit(SubColumn{.column = *_children[i], .index = i + 1});
    }
    for (const auto& sub : _row_group_columns) {
      visit(sub);
    }
  }

  BlockWindow Locate(uint64_t row, BlockWindow hint = {}) const noexcept;

  virtual void CollectBlocks(uint64_t first, uint64_t last,
                             TrackedVector<duckdb::FileRange>& out) const;

  virtual uint64_t RowGroupEnd(uint64_t row) const noexcept;

  virtual bool CachedUniformShreddedLeaf(ScanState&,
                                         std::span<const std::string_view>,
                                         duckdb::LogicalType&) const {
    return false;
  }

  TrackedUniquePtr<codecs::ColumnSegment> OpenSegment(size_t block,
                                                      ReadContext& ctx) const;

  ScanState InitScan(ReadContext& ctx) const {
    return InitScan(
      std::shared_ptr<ReadContext>{std::shared_ptr<ReadContext>{}, &ctx});
  }
  virtual ScanState InitScan(std::shared_ptr<ReadContext> ctx) const;

  virtual uint64_t GatherCursor(const ScanState& s) const noexcept {
    return s.window.begin + s.st.offset_in_column;
  }

  virtual duckdb::idx_t Scan(ScanState& s, duckdb::Vector& result,
                             duckdb::idx_t count) const;

  virtual duckdb::idx_t ScanCount(ScanState& s, duckdb::Vector& result,
                                  duckdb::idx_t count,
                                  duckdb::idx_t result_offset) const;

  virtual void Skip(ScanState& s, duckdb::idx_t count) const;

  virtual void GatherScatter(ScanState& s, uint64_t anchor,
                             const duckdb::SelectionVector& sel,
                             duckdb::idx_t hits, duckdb::Vector& out,
                             duckdb::idx_t at) const;

  virtual void GatherDense(ScanState& s, uint64_t anchor,
                           const duckdb::SelectionVector& sel,
                           duckdb::idx_t hits, duckdb::idx_t span,
                           duckdb::Vector& out) const;

  virtual duckdb::idx_t GatherFilter(
    ScanState& s, uint64_t anchor, duckdb::idx_t span,
    duckdb::SelectionVector& sel, duckdb::idx_t sel_count,
    const duckdb::TableFilter& filter, duckdb::TableFilterState& filter_state,
    NullCheckKind null_check, duckdb::Vector& result) const;

  class PointReader;

  virtual bool FetchPoint(PointReader& reader, uint64_t row,
                          duckdb::Vector& out, duckdb::idx_t out_offset) const;

  virtual bool ValidPoint(PointReader& reader, uint64_t row,
                          duckdb::Vector& scratch) const;

  class PointReader {
   public:
    PointReader(const SegmentColumns& col_reader, const ColumnReader& col,
                TrackedAllocator<> alloc, bool random_access = false);

    PointReader(const PointReader&) = delete;
    PointReader& operator=(const PointReader&) = delete;

    TrackedAllocator<> Allocator() const noexcept { return _ctx.Allocator(); }

    bool FetchRow(uint64_t row, duckdb::Vector& out, duckdb::idx_t out_offset) {
      return _stored ? FetchStored(row, out, out_offset)
                     : _reader->FetchPoint(*this, row, out, out_offset);
    }

    void FetchRows(std::span<const uint32_t> ids, uint32_t first_id,
                   duckdb::Vector& out, duckdb::idx_t out_offset) {
      if (_stored) [[likely]] {
        FetchStoredRows(ids, first_id, out, out_offset);
      } else {
        FetchPoints(ids, first_id, out, out_offset);
      }
    }

    bool ValidRow(uint64_t row, duckdb::Vector& scratch) {
      return _stored ? ValidStored(row, scratch)
                     : _reader->ValidPoint(*this, row, scratch);
    }

    bool FetchStored(uint64_t row, duckdb::Vector& out,
                     duckdb::idx_t out_offset);

    bool ValidStored(uint64_t row, duckdb::Vector& scratch);

   protected:
    struct OpenBlock {
      codecs::ColumnSegment* segment;
      codecs::ColumnFetchState* state;
      OpenBlock** slot;
      OpenBlock* next;
    };

    struct Blocks {
      Blocks(const ColumnReader* reader, TrackedAllocator<> alloc);

      const ColumnReader* reader;
      TrackedUniquePtr<OpenBlock*[]> open;
      BlockWindow window{};
    };

    OpenBlock& Block(Blocks& blocks, uint64_t row);
    void FetchOne(Blocks& blocks, uint64_t row, duckdb::Vector& out,
                  duckdb::idx_t out_offset);
    void FetchBlock(OpenBlock& block, duckdb::Vector& out,
                    const duckdb::SelectionVector& sel, duckdb::idx_t offset);
    void FetchBlocks(Blocks& blocks, std::span<const uint32_t> ids,
                     uint32_t first_id, duckdb::Vector& out,
                     duckdb::idx_t out_offset);
    void FetchStoredRows(std::span<const uint32_t> ids, uint32_t first_id,
                         duckdb::Vector& out, duckdb::idx_t out_offset);
    void FetchPoints(std::span<const uint32_t> ids, uint32_t first_id,
                     duckdb::Vector& out, duckdb::idx_t out_offset);
    void Evict(uint64_t incoming);

    ReadContext _ctx;
    const ColumnReader* _reader;
    bool _stored;
    Blocks _data;
    Blocks _validity;
    BlockArenas _arenas;
    std::array<OpenBlock*, 2> _opened{};
    std::array<uint64_t, 2> _opened_bytes{};
    TrackedVector<duckdb::idx_t> _local;
    TrackedVector<duckdb::idx_t> _fetched;
    duckdb::SelectionVector _sel;
  };

  class BlobPointReader final : public PointReader {
   public:
    using PointReader::PointReader;

    bytes_view FetchRow(uint64_t row) {
      auto& buf = _buf.Reset();
      if (!PointReader::FetchRow(row, buf, 0)) {
        return {};
      }
      return Bytes(buf, 0);
    }
    bytes_view FetchDoc(doc_id_t doc) {
      return FetchRow(static_cast<uint64_t>(doc) - doc_limits::min());
    }
    bool IsNullRow(uint64_t row) {
      return !PointReader::FetchRow(row, _buf.Reset(), 0);
    }
    bool IsNullDoc(doc_id_t doc) {
      return IsNullRow(static_cast<uint64_t>(doc) - doc_limits::min());
    }

    void FetchDocs(std::span<const doc_id_t> docs) {
      SDB_ASSERT(docs.size() <= STANDARD_VECTOR_SIZE);
      if (!_batch) {
        _batch.emplace(duckdb::LogicalType::BLOB);
      }
      PointReader::FetchRows(docs, doc_limits::min(), _batch->Reset(), 0);
    }
    bytes_view Fetched(size_t i) const {
      if (!duckdb::FlatVector::Validity(_batch->vector).RowIsValid(i)) {
        return {};
      }
      return Bytes(_batch->vector, i);
    }

   private:
    static bytes_view Bytes(const duckdb::Vector& v, size_t i) {
      const auto& s = duckdb::FlatVector::GetData<duckdb::string_t>(v)[i];
      return {reinterpret_cast<const byte_type*>(s.GetData()), s.GetSize()};
    }

    VectorScratch _buf{duckdb::LogicalType::BLOB, 1};
    std::optional<VectorScratch> _batch;
  };

 protected:
  void FinishStats(duckdb::BaseStatistics stats);

  duckdb::idx_t ScanVector(ScanState& s, duckdb::Vector& result,
                           duckdb::idx_t count,
                           duckdb::ScanVectorType scan_type,
                           duckdb::idx_t base_result_offset = 0) const;

  virtual void NewOutputVector(ScanState& s) const;
  static void ResetOutput(const ColumnReader& reader, ScanState& s) {
    reader.NewOutputVector(s);
  }
  static const duckdb::shared_ptr<duckdb::DistinctStatistics>& SharedDistinct(
    const ColumnReader& reader) noexcept {
    return reader._distinct;
  }

  uint64_t _file_id = 0;
  duckdb::LogicalType _type;
  uint64_t _row_count = 0;
  const ColumnReader* _validity = nullptr;
  const ColumnReader* _validity_view = nullptr;
  std::span<const ColumnReader* const> _children;
  std::span<const SubColumn> _row_group_columns;
  uint64_t _array_size = 0;
  duckdb::shared_ptr<duckdb::DistinctStatistics> _distinct;
  duckdb::unique_ptr<duckdb::BaseStatistics> _stats;
  bool _in_memory = false;
  const ColumnReader* _patch_base = nullptr;

 private:
  void SkipRows(ScanState& s, duckdb::idx_t count) const;
  duckdb::idx_t ScanValues(ScanState& s, duckdb::Vector& result,
                           duckdb::idx_t count,
                           duckdb::ScanVectorType scan_type,
                           duckdb::idx_t result_offset) const;
  void Readahead(size_t block, ReadContext& ctx, ScanState* s) const noexcept;
  codecs::ColumnSegment Segment(size_t block, ReadContext& ctx) const;
  codecs::ColumnSegment& Open(size_t block, ReadContext& ctx,
                              MemoryArena& arena, ScanState* s = nullptr) const;
  bool NextSegment(BlockWindow& w) const noexcept;
  bool FetchSparse(ScanState& s, uint64_t anchor,
                   const duckdb::SelectionVector& sel, duckdb::idx_t hits,
                   duckdb::Vector& out, duckdb::idx_t at) const;
  void FetchInto(ScanState& s, std::span<const uint64_t> rows,
                 duckdb::sel_t* positions, duckdb::Vector& out,
                 duckdb::idx_t at) const;
  bool ValiditySpanAllValid(ScanState& s, uint64_t anchor,
                            duckdb::idx_t span) const;
  bool FiltersByBlock(const ScanState& s, uint64_t anchor, duckdb::idx_t span,
                      NullCheckKind null_check) const noexcept;
  duckdb::idx_t FilterBlock(ScanState& s, uint64_t anchor, duckdb::idx_t span,
                            duckdb::SelectionVector& sel,
                            duckdb::idx_t sel_count,
                            const duckdb::TableFilter& filter,
                            duckdb::TableFilterState& filter_state,
                            NullCheckKind null_check,
                            duckdb::Vector& result) const;
  duckdb::idx_t FilterBlocks(ScanState& s, uint64_t anchor, duckdb::idx_t span,
                             duckdb::SelectionVector& sel,
                             duckdb::idx_t sel_count,
                             const duckdb::TableFilter& filter,
                             duckdb::TableFilterState& filter_state,
                             NullCheckKind null_check,
                             duckdb::Vector& result) const;

  void BeginScanVector(ScanState& s) const;
  void GatherWindow(ScanState& s, uint64_t anchor,
                    const duckdb::SelectionVector& sel, duckdb::idx_t hits,
                    duckdb::idx_t span, duckdb::Vector& out,
                    duckdb::idx_t at) const;
  bool SelectNative(ScanState& s, const duckdb::SelectionVector& sel,
                    duckdb::idx_t hits, duckdb::idx_t span, duckdb::Vector& out,
                    duckdb::idx_t at, duckdb::ScanVectorType scan_type) const;
  bool SelectsAcross(const ScanState& s, duckdb::idx_t span) const noexcept;
  void SelectAcross(ScanState& s, const duckdb::SelectionVector& sel,
                    duckdb::idx_t hits, duckdb::idx_t span, duckdb::Vector& out,
                    duckdb::idx_t at) const;
  void SelectScanned(ScanState& s, const duckdb::SelectionVector& sel,
                     duckdb::idx_t hits, duckdb::idx_t span,
                     duckdb::Vector& out, duckdb::idx_t at) const;
  void OpenScanSegment(ScanState& s) const;
  void SkipTo(ScanState& s, uint64_t row) const;
  void SkipValidity(ScanState& s, duckdb::idx_t count) const;
  duckdb::ScanVectorType GetVectorScanType(ScanState& s, duckdb::idx_t count,
                                           duckdb::Vector& result) const;

  field_id _id;
  std::span<const ColumnBlockMeta> _segments;
  std::span<const uint64_t> _offsets;
  std::span<std::atomic<bool>> _touched;
  uint8_t _compression_level = 0;
  bool _frame_point_reads = false;
};

inline duckdb::Vector& ResetScratch(
  std::optional<ColumnReader::VectorScratch>& slot, const auto& type,
  duckdb::idx_t capacity = STANDARD_VECTOR_SIZE) {
  if (!slot || slot->cache.GetCapacity().GetIndex() < capacity) {
    slot.emplace(type, std::max<duckdb::idx_t>(capacity, STANDARD_VECTOR_SIZE));
  }
  return slot->Reset();
}

}  // namespace irs
