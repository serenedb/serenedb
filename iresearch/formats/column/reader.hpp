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
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/types/geometry_type.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/distinct.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/string/string.hpp"
#include "iresearch/utils/sync/lazy.hpp"
#include "iresearch/vector/cache.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/scan_type.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs {

struct BlockWindow {
  size_t block = 0;
  duckdb::idx_t begin = 0;
  duckdb::idx_t end = 0;
};

inline BlockWindow LocateWindow(std::span<const uint64_t> offsets, uint64_t row,
                                BlockWindow hint) noexcept {
  if (hint.end != 0) {
    if (row >= hint.begin && row < hint.end) {
      return hint;
    }
    const auto next = hint.block + 1;
    if (next + 1 < offsets.size() && row >= offsets[next] &&
        row < offsets[next + 1]) {
      return BlockWindow{next, offsets[next], offsets[next + 1]};
    }
  }
  SDB_ASSERT(row < offsets.back());
  const auto it =
    BranchlessPartitionPoint(offsets.data(), offsets.size(),
                             [row](uint64_t offset) { return offset <= row; });
  const auto block = static_cast<size_t>(it - offsets.data()) - 1;
  return BlockWindow{block, offsets[block], offsets[block + 1]};
}
class RunWindow;
struct DistinctState;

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
  } else {
    size_t run = 1;
    while (i + run < rows.size() && rows[i + run] == rows[i + run - 1] + 1) {
      ++run;
    }
    return run;
  }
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

struct ListPart {
  uint64_t row = 0;
  uint64_t code = 0;
  uint64_t elem = 0;
};

struct ColumnMeta;

struct RowGroupZone {
  duckdb::BaseStatistics statistics;
  uint64_t row_count = 0;
};

struct RowGroupMeta {
  uint64_t row_count = 0;
  std::unique_ptr<ColumnMeta> unshredded;
  std::unique_ptr<ColumnMeta> shredded;
  std::unique_ptr<ColumnMeta> kinds;
  std::vector<RowGroupZone> zones;
  uint8_t kind = 0;
};

struct ColumnMeta {
  field_id id = 0;
  duckdb::LogicalType type;
  std::vector<ColumnBlockMeta> data;
  std::vector<ColumnBlockMeta> validity;
  std::vector<ColumnMeta> children;
  std::vector<RowGroupMeta> row_groups;
  std::vector<ListPart> list_parts;
  std::shared_ptr<duckdb::DistinctStatistics> distinct;
  uint8_t compression_level = 0;
};

void SerializeColumnMeta(duckdb::BinarySerializer& s, const ColumnMeta& meta);
ColumnMeta DeserializeColumnMeta(duckdb::BinaryDeserializer& d);

struct RowGroupScanState;
struct ListScanState;
class GeometryColumnReader;

class ColumnReader {
 public:
  struct VectorScratch {
    explicit VectorScratch(const duckdb::LogicalType& type,
                           duckdb::idx_t capacity = STANDARD_VECTOR_SIZE)
      : cache{duckdb::Allocator::DefaultAllocator(), type, capacity},
        vector{cache} {}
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
    ScanState();
    ScanState(ScanState&&) noexcept;
    ScanState& operator=(ScanState&&) noexcept;
    ~ScanState();

    std::shared_ptr<ReadContext> ctx;
    ScanColumn column;
    codecs::ColumnScanState st;
    BlockWindow window{};
    std::unique_ptr<codecs::SharedScanState> shared_state;
    std::vector<std::unique_ptr<codecs::ColumnSegment>> segments;
    std::vector<ScanState> child_states;
    std::unique_ptr<RowGroupScanState> row_groups;
    size_t opened_block = std::numeric_limits<size_t>::max();
    double read_share = 0;
    codecs::CodesPlace codes_place;
    size_t advised_end = 0;
    uint32_t unread_children = 0;
    size_t ask_at = 0;
    size_t unseen_block = 0;
    DistinctState* distinct = nullptr;
    std::optional<ScanColumn> projected;
    duckdb::SelectionVector sel;
    duckdb::SelectionVector piece;
    duckdb::SelectionVector window_sel;
    duckdb::ValidityMask validity_spare;
    std::unique_ptr<VectorScratch> scanned;
    std::unique_ptr<ListScanState> list;
    struct Fetch {
      std::unique_ptr<codecs::ColumnSegment> segment;
      codecs::ColumnFetchState state;
    };
    Fetch fetch;
    BlockWindow fetch_window{};
    std::vector<Fetch> retired_fetches;
    std::vector<ScanState> retired_states;
  };

  struct SubColumn {
    const ColumnReader& column;
    size_t index = 0;
    uint64_t first_row = 0;
  };

  virtual ~ColumnReader() = default;

  static std::unique_ptr<ColumnReader> Make(const ColumnMeta& meta,
                                            uint64_t cache_id);

  field_id Id() const noexcept { return _id; }
  const duckdb::LogicalType& Type() const noexcept { return _type; }
  uint64_t RowCount() const noexcept { return _row_count; }
  bool InMemory() const noexcept { return _in_memory; }
  const ColumnReader* PatchBase() const noexcept { return _patch_base; }
  bool Patched() const noexcept { return _patch_base != nullptr; }

  virtual const GeometryColumnReader* ShreddedGeometry() const noexcept {
    return nullptr;
  }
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
    return _distinct;
  }
  uint8_t CompressionLevel() const noexcept { return _compression_level; }
  bool PointReadsDecodeFrames() const noexcept { return _frame_point_reads; }
  uint64_t CacheId() const noexcept { return _cache_id; }

  const duckdb::BaseStatistics& MergedStatistics() const noexcept {
    return *_stats;
  }

  const ColumnReader* Child() const noexcept {
    return (_type.id() == duckdb::LogicalTypeId::ARRAY ||
            _type.id() == duckdb::LogicalTypeId::LIST ||
            _type.id() == duckdb::LogicalTypeId::MAP) &&
               !_children.empty()
             ? _children.front().get()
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

  struct Zone {
    size_t index = 0;
    uint64_t begin = 0;
    uint64_t end = 0;
    const duckdb::BaseStatistics* statistics = nullptr;
  };

  virtual Zone ZoneAt(uint64_t row, const Zone& hint) const noexcept;

  void ForEachZone(uint64_t begin, uint64_t end,
                   absl::FunctionRef<void(const Zone&)> visit) const;

  virtual uint64_t CollectBlocks(uint64_t first, uint64_t last,
                                 std::vector<duckdb::FileRange>& out) const;

  virtual uint64_t RowGroupEnd(uint64_t row) const noexcept;

  virtual bool CachedUniformShreddedLeaf(ScanState&,
                                         std::span<const std::string_view>,
                                         duckdb::LogicalType&) const {
    return false;
  }

  std::unique_ptr<codecs::ColumnSegment> OpenSegment(size_t block,
                                                     ReadContext& ctx) const {
    return Open(block, ctx);
  }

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

  bool HoldsOneValue(size_t block) const noexcept;
  bool ListsValues(size_t block, const ScanColumn& column) const noexcept {
    return Functions(block, column).distinct_values != nullptr;
  }
  bool RepeatsRuns(size_t block, const ScanColumn& column) const noexcept {
    return Functions(block, column).repeat_runs != nullptr;
  }

  std::optional<codecs::DistinctScan> DistinctValues(
    ScanState& s, uint64_t row, uint64_t end, duckdb::idx_t most,
    duckdb::TableFilterState* filter_state, duckdb::Vector& result) const;

  void MarkChanges(ScanState& s, RunWindow& window) const;
  uint64_t RepeatRuns(ScanState& s, const RunWindow& window,
                      duckdb::Vector& result,
                      duckdb::idx_t result_offset) const;

  uint64_t DifferentRows(bool alone) const noexcept;

  virtual void GatherScatter(ScanState& s, uint64_t anchor,
                             const duckdb::SelectionVector& sel,
                             duckdb::idx_t hits, duckdb::Vector& out,
                             duckdb::idx_t at) const;

  virtual void GatherDense(ScanState& s, uint64_t anchor,
                           const duckdb::SelectionVector& sel,
                           duckdb::idx_t hits, duckdb::idx_t span,
                           duckdb::Vector& out) const;

  virtual duckdb::idx_t GatherFilter(ScanState& s, uint64_t anchor,
                                     duckdb::idx_t span,
                                     duckdb::SelectionVector& sel,
                                     duckdb::idx_t sel_count,
                                     duckdb::TableFilterState& filter_state,
                                     NullCheckKind null_check,
                                     duckdb::Vector& result) const;

  class PointReader;

  virtual bool FetchPoint(PointReader& reader, uint64_t row,
                          duckdb::Vector& out, duckdb::idx_t out_offset) const {
    return reader.FetchStored(row, out, out_offset);
  }

  virtual bool ValidPoint(PointReader& reader, uint64_t row,
                          duckdb::Vector& scratch) const {
    return reader.ValidStored(row, scratch);
  }

  virtual void FetchPoints(PointReader& reader, std::span<const doc_id_t> docs,
                           duckdb::Vector& out, duckdb::idx_t at) const;

  static constexpr duckdb::idx_t kPointDensity = 64;

  static constexpr bool AreSparse(duckdb::idx_t rows, duckdb::idx_t span,
                                  duckdb::idx_t density) noexcept {
    constexpr duckdb::idx_t kCostOfScan = 16;
    return rows <= kCostOfScan || rows * density <= span;
  }

  virtual duckdb::idx_t PointDensity() const noexcept { return kPointDensity; }

  virtual void FetchValues(PointReader& reader, uint64_t first, uint64_t count,
                           duckdb::Vector& out, duckdb::idx_t at) const;

  virtual void FetchScattered(PointReader& reader,
                              std::span<const doc_id_t> rows,
                              duckdb::Vector& out, duckdb::idx_t at) const;

  class PointReader {
   public:
    PointReader(const SegmentReader& col_reader, const ColumnReader& col,
                bool random_access = false, const ScanColumn& column = {});

    PointReader(const PointReader&) = delete;
    PointReader& operator=(const PointReader&) = delete;

    void SetCache(duckdb::GlobalObjectCache::Handle cache) noexcept {
      _ctx.SetCache(std::move(cache));
    }

    const ScanColumn& Column() const noexcept { return _column; }

    bool FetchRow(uint64_t row, duckdb::Vector& out, duckdb::idx_t out_offset) {
      return _stored ? FetchStored(row, out, out_offset)
                     : _reader->FetchPoint(*this, row, out, out_offset);
    }

    void FetchRows(std::span<const doc_id_t> docs, duckdb::Vector& out,
                   duckdb::idx_t out_offset) {
      if (_stored) [[likely]] {
        FetchStoredRows(docs, out, out_offset);
      } else {
        _reader->FetchPoints(*this, docs, out, out_offset);
      }
    }

    bool ValidRow(uint64_t row, duckdb::Vector& scratch) {
      return _stored ? ValidStored(row, scratch)
                     : _reader->ValidPoint(*this, row, scratch);
    }

    bool FetchStored(uint64_t row, duckdb::Vector& out,
                     duckdb::idx_t out_offset);

    bool ValidStored(uint64_t row, duckdb::Vector& scratch);

    void FetchPart(const ColumnReader& part, uint64_t first, uint64_t count,
                   duckdb::Vector& out, duckdb::idx_t at) {
      FetchRange(PartOf(part).blocks, first, count, out, at);
    }

    void FetchPart(const ColumnReader& part, std::span<const doc_id_t> rows,
                   duckdb::Vector& out, duckdb::idx_t at) {
      FetchBlocks(PartOf(part).blocks, rows, out, at);
    }

    std::span<const doc_id_t> RowsFrom(uint64_t begin,
                                       std::span<const doc_id_t> docs);

    std::span<uint64_t> FetchNumbers(const ColumnReader& part, uint64_t first,
                                     uint64_t count);
    std::span<uint64_t> FetchNumbers(const ColumnReader& part,
                                     std::span<const doc_id_t> rows);

    struct ListRows {
      struct List {
        uint64_t code;
        uint32_t row;
      };
      struct Range {
        uint64_t begin;
        uint64_t count;
      };

      std::vector<doc_id_t> asked;
      std::vector<List> lists;
      std::vector<Range> ranges;
      std::vector<doc_id_t> ends;
      std::vector<doc_id_t> elems;
    };

    ListRows& RowsOf(const ColumnReader& part) { return PartOf(part).rows; }

    duckdb::Vector& Values(const ColumnReader& part,
                           const duckdb::LogicalType& type);

    uint32_t UnreadChildren() const noexcept { return _unread_children; }
    void SetUnreadChildren(uint32_t unread) noexcept {
      _unread_children = unread;
    }

   protected:
    struct OpenBlock {
      std::unique_ptr<codecs::ColumnSegment> segment;
      codecs::ColumnFetchState state;
      uint64_t bytes = 0;
      uint64_t last_use = 0;
    };

    struct Blocks {
      explicit Blocks(const ColumnReader* reader, const ScanColumn& column = {})
        : reader{reader},
          column{column},
          open(reader ? reader->DataBlocks().size() : 0) {}

      const ColumnReader* reader;
      ScanColumn column;
      std::vector<OpenBlock> open;
      BlockWindow window{};
    };

    struct Part {
      explicit Part(const ColumnReader& column) : blocks{&column} {}

      Blocks blocks;
      ListRows rows;
      std::unique_ptr<VectorScratch> numbers;
      std::unique_ptr<VectorScratch> values;
    };

    Part& PartOf(const ColumnReader& column);
    void FetchRange(Blocks& blocks, uint64_t first, uint64_t count,
                    duckdb::Vector& out, duckdb::idx_t at);
    OpenBlock& Block(Blocks& blocks, uint64_t row);
    void FetchOne(Blocks& blocks, uint64_t row, duckdb::Vector& out,
                  duckdb::idx_t out_offset);
    void FetchBlock(OpenBlock& block, duckdb::Vector& out,
                    const duckdb::SelectionVector& sel, duckdb::idx_t offset);
    void FetchBlocks(Blocks& blocks, std::span<const doc_id_t> docs,
                     duckdb::Vector& out, duckdb::idx_t out_offset);
    void FetchStoredRows(std::span<const doc_id_t> docs, duckdb::Vector& out,
                         duckdb::idx_t out_offset);
    void Evict(uint64_t incoming);

    ReadContext _ctx;
    const ColumnReader* _reader;
    ScanColumn _column;
    bool _stored;
    uint32_t _unread_children = 0;
    Blocks _data;
    Blocks _validity;
    std::vector<OpenBlock*> _open;
    uint64_t _open_bytes = 0;
    uint64_t _uses = 0;
    ScratchVector<duckdb::idx_t> _local;
    std::vector<duckdb::idx_t> _fetched;
    ScratchVector<doc_id_t> _rows;
    duckdb::SelectionVector _sel;
    irs::containers::FlatHashMap<const ColumnReader*, std::unique_ptr<Part>>
      _parts;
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
      return FetchRow(static_cast<uint32_t>(doc));
    }
    bool IsNullRow(uint64_t row) {
      return !PointReader::FetchRow(row, _buf.Reset(), 0);
    }
    bool IsNullDoc(doc_id_t doc) {
      return IsNullRow(static_cast<uint32_t>(doc));
    }

    void FetchDocs(std::span<const doc_id_t> docs) {
      SDB_ASSERT(docs.size() <= STANDARD_VECTOR_SIZE);
      if (!_batch) {
        _batch = std::make_unique<VectorScratch>(duckdb::LogicalType::BLOB);
      }
      PointReader::FetchRows(docs, _batch->Reset(), 0);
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
    std::unique_ptr<VectorScratch> _batch;
  };

 protected:
  ColumnReader(field_id id, duckdb::LogicalType type,
               std::span<const ColumnBlockMeta> segments,
               std::unique_ptr<ColumnReader> validity,
               std::vector<std::unique_ptr<ColumnReader>> children);

  void FinishStats(duckdb::BaseStatistics stats);

  duckdb::idx_t ScanVector(ScanState& s, duckdb::Vector& result,
                           duckdb::idx_t count,
                           duckdb::ScanVectorType scan_type,
                           duckdb::idx_t base_result_offset = 0) const;

  virtual void NewOutputVector(ScanState& s) const;
  static void ResetOutput(const ColumnReader& reader, ScanState& s) {
    reader.NewOutputVector(s);
  }
  uint64_t _cache_id = 0;
  duckdb::LogicalType _type;
  uint64_t _row_count = 0;
  std::unique_ptr<ColumnReader> _validity;
  const ColumnReader* _validity_view = nullptr;
  std::vector<std::unique_ptr<ColumnReader>> _children;
  std::vector<SubColumn> _row_group_columns;
  uint64_t _array_size = 0;
  const duckdb::DistinctStatistics* _distinct = nullptr;
  std::unique_ptr<duckdb::BaseStatistics> _stats;
  bool _in_memory = false;
  bool _frame_point_reads = false;
  const ColumnReader* _patch_base = nullptr;

 private:
  void SkipRows(ScanState& s, duckdb::idx_t count) const;
  duckdb::idx_t ScanValues(ScanState& s, duckdb::Vector& result,
                           duckdb::idx_t count,
                           duckdb::ScanVectorType scan_type,
                           duckdb::idx_t result_offset) const;
  const codecs::DecompressionFunction& Functions(
    size_t block, const ScanColumn& column) const noexcept {
    const auto& m = _segments[block];
    return m.codec->Functions(column.ForBlock(m.statistics).Output());
  }
  void Readahead(size_t block, ReadContext& ctx, const ScanColumn& column,
                 ScanState* s) const noexcept;
  using BlockRanges = std::array<duckdb::FileRange, 2>;
  BlockRanges RangesOf(size_t block, const ScanState& s,
                       bool leaves_out) const noexcept;
  size_t InMemoryUntil(size_t block, const duckdb::InputFile& file,
                       const ScanState& s, bool leaves_out) const noexcept;
  void AskAhead(size_t last, const duckdb::InputFile& file, ScanState& s,
                bool leaves_out) const noexcept;
  struct BlockReads {
    bool codes = true;
    bool texts = true;
  };

  struct BlockNote {
    std::atomic<uint32_t> different_rows{0};
    std::atomic<uint64_t> codes{0};
  };

  BlockNote& NoteOf(size_t block) const;
  std::optional<duckdb::FileRange> KnownCodes(size_t block) const noexcept;
  BlockReads ReadsOf(size_t block, const ScanColumn& column,
                     const ScanState* s) const noexcept;
  duckdb::FileRange Unread(size_t block, BlockReads reads,
                           const duckdb::FileRange& codes) const noexcept;
  duckdb::FileRange GuessUnread(size_t block, BlockReads reads,
                                const ScanState& s) const noexcept;
  void PrefetchParts(size_t block, const ReadContext& ctx,
                     const ScanColumn& column, ScanState* s) const;
  std::unique_ptr<codecs::ColumnSegment> Open(size_t block, ReadContext& ctx,
                                              const ScanColumn& column = {},
                                              ScanState* s = nullptr) const;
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
                            duckdb::TableFilterState& filter_state,
                            NullCheckKind null_check,
                            duckdb::Vector& result) const;
  duckdb::idx_t FilterBlocks(ScanState& s, uint64_t anchor, duckdb::idx_t span,
                             duckdb::SelectionVector& sel,
                             duckdb::idx_t sel_count,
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
  void OpenAt(ScanState& s, uint64_t row) const;
  void NoteDifferentRows(size_t block, uint64_t rows) const;
  void SkipTo(ScanState& s, uint64_t row) const;
  void SkipValidity(ScanState& s, duckdb::idx_t count) const;
  duckdb::ScanVectorType GetVectorScanType(ScanState& s, duckdb::idx_t count,
                                           duckdb::Vector& result) const;

  field_id _id;
  std::unique_ptr<std::atomic<bool>[]> _touched;
  Lazy<std::unique_ptr<BlockNote[]>> _notes;
  std::span<const ColumnBlockMeta> _segments;
  std::vector<uint64_t> _offsets;
  uint8_t _compression_level = 0;
};

const ColumnReader& ListEndsColumn(const ColumnReader& list);

duckdb::idx_t ScanListEnds(const ColumnReader& list, ColumnReader::ScanState& s,
                           duckdb::Vector& ends, duckdb::idx_t count);

duckdb::idx_t ScanListCodes(const ColumnReader& list,
                            ColumnReader::ScanState& s, duckdb::Vector& codes,
                            duckdb::idx_t count);

inline duckdb::Vector& ResetScratch(
  std::unique_ptr<ColumnReader::VectorScratch>& slot, const auto& type,
  duckdb::idx_t capacity = STANDARD_VECTOR_SIZE) {
  if (!slot || slot->cache.GetCapacity().GetIndex() < capacity) {
    slot = std::make_unique<ColumnReader::VectorScratch>(
      type, std::max<duckdb::idx_t>(capacity, STANDARD_VECTOR_SIZE));
  }
  return slot->Reset();
}

uint64_t BlockRows(std::span<const ColumnBlockMeta> blocks) noexcept;

double ReadShare(const ColumnReader::ScanState& s) noexcept;

double LargestReadShare(const auto& columns) noexcept {
  double share = 0;
  for (const auto& column : columns) {
    if (column.state) {
      share = std::max(share, ReadShare(*column.state));
    }
  }
  return share;
}

uint64_t BlockBytes(std::span<const ColumnBlockMeta> blocks) noexcept;

uint64_t StoredBytes(const ColumnReader& column);

uint64_t LargestBlock(const ColumnReader& column);

}  // namespace irs
