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
#include <cstdint>
#include <duckdb/common/allocator.hpp>
#include <duckdb/common/enums/scan_vector_type.hpp>
#include <duckdb/common/insertion_order_preserving_map.hpp>
#include <duckdb/common/types.hpp>
#include <duckdb/common/types/selection_vector.hpp>
#include <duckdb/common/types/vector.hpp>
#include <duckdb/common/types/vector_cache.hpp>
#include <duckdb/planner/table_filter.hpp>
#include <duckdb/planner/table_filter_state.hpp>
#include <duckdb/storage/buffer/buffer_handle.hpp>
#include <duckdb/storage/statistics/base_statistics.hpp>
#include <duckdb/storage/statistics/string_stats.hpp>
#include <duckdb/storage/storage_info.hpp>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/codec_type.hpp"
#include "iresearch/formats/column/codecs/tuning.hpp"
#include "iresearch/formats/column/column_output.hpp"
#include "iresearch/formats/column/internal/write_chunk.hpp"
#include "iresearch/formats/column/internal/write_context.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs::codecs {

struct Codec;
struct CompressionFunction;
struct DecompressionFunction;

enum class CompressionValidity : uint8_t {
  RequiresValidity,
  NoValidityRequired,
};

struct SegmentScanState {
  virtual ~SegmentScanState() = default;

  template<typename T>
  T& Cast() noexcept {
    return utils::downCast<T>(*this);
  }
};

struct SharedScanState {
  uint64_t file_id = 0;
  uint64_t offset = 0;
  uint64_t size = 0;
  std::shared_ptr<const SegmentScanState> decoded;
};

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

inline duckdb::Vector& Scratch(std::unique_ptr<VectorScratch>& scratch,
                               const duckdb::LogicalType& type,
                               duckdb::idx_t capacity = STANDARD_VECTOR_SIZE) {
  if (!scratch || scratch->vector.GetType() != type ||
      scratch->cache.GetCapacity().GetIndex() < capacity) {
    scratch = std::make_unique<VectorScratch>(
      type, std::max<duckdb::idx_t>(capacity, STANDARD_VECTOR_SIZE));
    return scratch->vector;
  }
  return scratch->Reset();
}

template<typename State, typename Emit>
void EmitAs(const duckdb::BaseStatistics& stats, State& state,
            duckdb::Vector& result, Emit&& emit) {
  const bool ascii = !duckdb::StringStats::CanContainUnicode(stats);
  Resolve(
    ForSegment(state.spec.output, ascii),
    [&]<ColumnOutput O>() IRS_FORCE_INLINE {
      if constexpr (IsLength(O)) {
        auto& heap = Scratch(state.values, duckdb::LogicalType::VARCHAR);
        auto* out = duckdb::FlatVector::GetDataMutable<int64_t>(result);
        emit(heap, [out](duckdb::idx_t at, duckdb::string_t value)
                     IRS_FORCE_INLINE { out[at] = Output<O>::Of(value); });
      } else if constexpr (O == ColumnOutput::Substring) {
        auto* out =
          duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
        emit(result,
             [out, args = state.spec.args, ascii](duckdb::idx_t at,
                                                  duckdb::string_t value)
               IRS_FORCE_INLINE { out[at] = SliceOf(value, args, ascii); });
      } else {
        auto* out =
          duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
        emit(result, [out](duckdb::idx_t at, duckdb::string_t value)
                       IRS_FORCE_INLINE { out[at] = value; });
      }
    });
}

struct ColumnSegment {
  duckdb::BufferHandle Pin() const;

  const DecompressionFunction& function;
  const duckdb::LogicalType& type;
  const duckdb::BaseStatistics& stats;
  ReadContext& ctx;
  duckdb::shared_ptr<duckdb::BlockHandle> block;
  ReadContext::CacheSlot cache_slot;
  uint64_t count = 0;
  uint64_t size = 0;
  duckdb::CompressionType codec =
    duckdb::CompressionType::COMPRESSION_UNCOMPRESSED;
  uint64_t shared_offset = 0;
  uint64_t shared_size = 0;
  SharedScanState* shared_state = nullptr;
};

struct ColumnScanState {
  uint64_t GetPositionInSegment() const noexcept { return offset_in_column; }

  std::unique_ptr<SegmentScanState> scan_state;
  std::vector<std::unique_ptr<SegmentScanState>> previous_states;
  uint64_t offset_in_column = 0;
  uint64_t internal_index = 0;
  uint64_t last_offset = 0;
  bool dynamic_filter = false;
  OutputSpec spec = kValuesOutput;
  std::unique_ptr<VectorScratch> values;
};

class [[nodiscard]] ScopedOutput final {
 public:
  ScopedOutput(ColumnScanState& state, const OutputSpec& output) noexcept
    : _state{state}, _saved{std::exchange(state.spec, output)} {}
  ScopedOutput(const ScopedOutput&) = delete;
  ScopedOutput& operator=(const ScopedOutput&) = delete;
  ~ScopedOutput() { _state.spec = _saved; }

 private:
  ColumnScanState& _state;
  OutputSpec _saved;
};

struct ColumnFetchState {
  duckdb::BufferHandle& GetOrInsertHandle(const ColumnSegment& segment);

  template<typename T, typename Create>
  IRS_FORCE_INLINE T& GetOrCreateSegmentState(Create&& create) {
    if (!segment_state) {
      segment_state = create();
    }
    return segment_state->template Cast<T>();
  }

  duckdb::BufferHandle handle;
  std::unique_ptr<SegmentScanState> segment_state;
  OutputSpec spec = kValuesOutput;
  std::unique_ptr<VectorScratch> values;
};

using FlushSegmentFn = absl::FunctionRef<void(
  const Codec& codec, duckdb::BaseStatistics stats, uint64_t rows,
  std::string_view bytes, std::string_view shared)>;

enum class StateId : uint8_t {
  NumericValues,
  NumericLz4,
  NumericZstd,
  NumericScratch,
  WideValues,
  Raw,
  For,
  Bitpacking,
  Steps,
  Delta,
  DeltaBitpacking,
  Runs,
  Rle,
  RleBitpacking,
  Entries,
  Dict,
  DictBitpacking,
  RoaringContainers,
  TextValues,
  TextWindow,
  TextLz4,
  TextZstd,
  TextFsst,
  TextFsstPlus,
  TextOnPair,
  TextFsst12,
  TextDictLz4,
  TextDictZstd,
  TextDictFsst,
  TextDictFsstPlus,
  TextDictOnPair,
  TextDictFsst12,
  FsstEncoder,
  FsstPlusEncoder,
  Fsst12Encoder,
  TextLz4Sizes,
  TextZstdSizes,
  AlpSample,
  AlprdSample,
  WideEntries,
};

consteval StateId TextState(Shape shape, ByteCodec leaf) noexcept {
  return static_cast<StateId>(
    std::to_underlying(shape == Shape::Dictionary ? StateId::TextDictLz4
                                                  : StateId::TextLz4) +
    std::to_underlying(leaf) - std::to_underlying(ByteCodec::Lz4));
}

static_assert(TextState(Shape::Plain, ByteCodec::Fsst12) ==
              StateId::TextFsst12);
static_assert(TextState(Shape::Dictionary, ByteCodec::Fsst12) ==
              StateId::TextDictFsst12);

consteval StateId FsstEncoderState(ByteCodec leaf) noexcept {
  switch (leaf) {
    case ByteCodec::FsstPlus:
      return StateId::FsstPlusEncoder;
    case ByteCodec::Fsst12:
      return StateId::Fsst12Encoder;
    default:
      return StateId::FsstEncoder;
  }
}

struct State {
  virtual ~State() = default;
};

struct ColumnDataCheckpointData {
  template<typename S, typename... Args>
  S& Get(Args&&... args) {
    auto& state = states[std::to_underlying(S::kId)];
    if (!state) {
      state = std::make_unique<S>(*this, std::forward<Args>(args)...);
    }
    return static_cast<S&>(*state);
  }

  template<typename S>
  S* Find() noexcept {
    return static_cast<S*>(states[std::to_underlying(S::kId)].get());
  }

  const duckdb::LogicalType& type;
  WriteContext* ctx = nullptr;
  FlushSegmentFn flush;
  ColCodecParams params;
  ColumnTuning& tuning;
  CodecSet disabled;
  bool contested = false;
  uint8_t option = 0;
  WriteRows rows;
  std::array<std::unique_ptr<State>, magic_enum::enum_count<StateId>()> states;
};

inline double ScoreOfBytes(uint64_t bytes,
                           const ColumnDataCheckpointData& data) noexcept {
  return static_cast<double>(bytes) /
         static_cast<double>(data.rows.count != 0 ? data.rows.count : 1);
}

struct CompressionFunction {
  double (*analyze)(ColumnDataCheckpointData& data, double bound) = nullptr;
  bool (*compress)(const Codec& codec,
                   ColumnDataCheckpointData& data) = nullptr;
  double (*estimate)(ColumnDataCheckpointData& data) = nullptr;
};

using CompressionFunctions = std::span<const CompressionFunction>;

inline constexpr uint64_t kBlockSize = duckdb::Storage::DEFAULT_BLOCK_SIZE;
inline constexpr duckdb::idx_t kSparseRows = 64;

class CompressedSegment {
 public:
  CompressedSegment(const Codec& codec, const duckdb::LogicalType& type);

  void Reset();

  duckdb::data_ptr_t Data() noexcept { return _buffer.get(); }

  void Flush(ColumnDataCheckpointData& checkpoint_data, uint64_t size);

  uint64_t count = 0;
  uint64_t stored = 0;
  duckdb::BaseStatistics stats;

 private:
  const Codec& _codec;
  duckdb::LogicalType _type;
  std::unique_ptr<duckdb::data_t[]> _buffer;
};

struct DecompressionFunction {
  std::unique_ptr<SegmentScanState> (*init_scan)(
    const ColumnSegment& segment, const OutputSpec& output) = nullptr;
  void (*scan)(const ColumnSegment& segment, ColumnScanState& state,
               duckdb::idx_t scan_count, duckdb::Vector& result,
               duckdb::idx_t result_offset,
               duckdb::ScanVectorType scan_type) = nullptr;
  void (*select)(const ColumnSegment& segment, ColumnScanState& state,
                 duckdb::idx_t vector_count, duckdb::Vector& result,
                 duckdb::idx_t result_offset,
                 const duckdb::SelectionVector& sel, duckdb::idx_t sel_count,
                 duckdb::ScanVectorType scan_type) = nullptr;
  void (*filter)(const ColumnSegment& segment, ColumnScanState& state,
                 duckdb::idx_t vector_count, duckdb::Vector& result,
                 duckdb::SelectionVector& sel, duckdb::idx_t& sel_count,
                 const duckdb::TableFilter& filter,
                 duckdb::TableFilterState& filter_state) = nullptr;
  void (*fetch_rows)(const ColumnSegment& segment, ColumnFetchState& state,
                     const duckdb::idx_t* rows, duckdb::idx_t count,
                     duckdb::Vector& result,
                     const duckdb::SelectionVector& result_sel,
                     duckdb::idx_t result_offset) = nullptr;
  void (*skip)(const ColumnSegment& segment, ColumnScanState& state,
               duckdb::idx_t skip_count) = nullptr;
  duckdb::InsertionOrderPreservingMap<std::string> (*get_segment_info)(
    const ColumnSegment& segment) = nullptr;
  bool (*reads_prefix)(const duckdb::BaseStatistics& stats,
                       ScanReads reads) noexcept = nullptr;
  uint64_t (*prefix_bytes)(duckdb::const_data_ptr_t base, uint64_t size,
                           ScanReads reads) noexcept = nullptr;
  CompressionValidity validity = CompressionValidity::RequiresValidity;
};

struct Codec {
  duckdb::CompressionType type =
    duckdb::CompressionType::COMPRESSION_UNCOMPRESSED;
  CompressionFunctions compression;
  const DecompressionFunction& decompression;
};

void CompressAuto(ColumnDataCheckpointData& data);

inline constexpr CodecSet kCodesGroup =
  CodecSet{}
    .set(std::to_underlying(duckdb::CompressionType::COMPRESSION_BITPACKING))
    .set(std::to_underlying(duckdb::CompressionType::COMPRESSION_RLE));

constexpr bool CodesCodec(duckdb::CompressionType type) noexcept {
  const auto index = std::to_underlying(type);
  return index < kCodesGroup.size() && kCodesGroup.test(index);
}

void CompressAutoCodes(
  std::span<uint32_t> codes,
  absl::FunctionRef<void(duckdb::CompressionType codec, std::string_view bytes)>
    write);

bool CompressAs(const Codec& codec, ColumnDataCheckpointData& data);

void CompressUncompressed(ColumnDataCheckpointData& data);

void Compress(duckdb::CompressionType method, ColumnDataCheckpointData& data);

[[noreturn]] void ThrowCorrupted(std::string_view codec, std::string_view what);

duckdb::idx_t FilterRows(duckdb::SelectionVector& sel, duckdb::Vector& values,
                         duckdb::TableFilterState& filter_state,
                         duckdb::idx_t count, duckdb::idx_t& sel_count);

template<typename Joins, typename Visit>
IRS_FORCE_INLINE void ForEachRun(const duckdb::SelectionVector& rows,
                                 duckdb::idx_t begin, duckdb::idx_t end,
                                 Joins&& joins, Visit&& visit) {
  for (duckdb::idx_t i = begin; i < end;) {
    const auto first = rows.get_index(i);
    auto last = first;
    auto j = i + 1;
    for (; j < end && joins(last, rows.get_index(j)); ++j) {
      last = rows.get_index(j);
    }
    visit(i, j, first, last + 1);
    i = j;
  }
}

IRS_FORCE_INLINE inline bool Contiguous(duckdb::idx_t last,
                                        duckdb::idx_t next) noexcept {
  return next == last + 1;
}

template<ColumnOutput O>
duckdb::Vector& ValuesFor(ColumnScanState& state,
                          const duckdb::LogicalType& type,
                          duckdb::Vector& result) {
  if constexpr (IsDerived(O)) {
    return Scratch(state.values, type);
  } else {
    return result;
  }
}

template<ColumnOutput O>
duckdb::idx_t FilterValues(duckdb::Vector& values, duckdb::SelectionVector& sel,
                           duckdb::idx_t sel_count,
                           duckdb::TableFilterState& filter_state,
                           duckdb::idx_t span, duckdb::Vector& result,
                           OutputArgs args, bool ascii) {
  const auto kept = FilterRows(sel, values, filter_state, span, sel_count);
  if constexpr (IsDerived(O)) {
    const auto survivor = [&sel](duckdb::idx_t i) { return sel.get_index(i); };
    WriteOutput<O>(values, kept, survivor, survivor, result, args, ascii);
  }
  return kept;
}

}  // namespace irs::codecs
