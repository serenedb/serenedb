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
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/tuning.hpp"
#include "iresearch/formats/column/codecs/type.hpp"
#include "iresearch/formats/column/filter/state.hpp"
#include "iresearch/formats/column/output.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/write_chunk.hpp"
#include "iresearch/formats/column/write_context.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/io/buffer/block_size.hpp"
#include "iresearch/io/buffer/handle.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/insertion_order_preserving_map.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/scan_type.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"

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
};

struct SharedScanState {
  uint64_t cache_id = 0;
  uint64_t offset = 0;
  uint64_t size = 0;
  std::shared_ptr<const SegmentScanState> decoded;
};

struct ColumnSegment {
  duckdb::BufferHandle Pin() const;

  const DecompressionFunction& function;
  const duckdb::LogicalType& type;
  const duckdb::BaseStatistics& stats;
  ReadContext& ctx;
  ScanColumn column;
  std::shared_ptr<duckdb::BlockHandle> block;
  ReadContext::CacheSlot cache_slot;
  uint64_t count = 0;
  uint64_t size = 0;
  duckdb::CompressionType codec =
    duckdb::CompressionType::COMPRESSION_UNCOMPRESSED;
  uint64_t shared_offset = 0;
  uint64_t shared_size = 0;
  SharedScanState* shared_state = nullptr;
};

enum class AcrossBlocks : uint8_t {
  No,
  Scanned,
  Gathered,
};

class BlockLooks {
 public:
  bool IsDue() {
    if (!_keeps_few || _resting == 0) {
      return _keeps_few;
    }
    --_resting;
    return false;
  }
  void Note(bool excluded) {
    _fruitless = excluded ? 0 : std::min(_fruitless + 1, kMostFruitless);
    _resting = (uint32_t{1} << _fruitless) >> kFewFruitless;
  }
  void NoteKept(uint64_t rows) { _keeps_few = rows <= kFewRows; }

 private:
  static constexpr uint64_t kFewRows = 4;
  static constexpr uint32_t kFewFruitless = 4;
  static constexpr uint32_t kMostFruitless = 9;

  bool _keeps_few = true;
  uint32_t _fruitless = 0;
  uint32_t _resting = 0;
};

struct ColumnScanState {
  uint64_t GetPositionInSegment() const noexcept { return offset_in_column; }

  std::unique_ptr<SegmentScanState> scan_state;
  std::vector<std::unique_ptr<SegmentScanState>> previous_states;
  uint64_t offset_in_column = 0;
  uint64_t internal_index = 0;
  uint64_t last_offset = 0;
  uint64_t rows_read = 0;
  uint64_t rows_expected = 0;
  uint64_t rows_offered = 0;
  uint64_t rows_to_come = 0;
  bool dynamic_filter = false;
  bool filter_only = false;
  bool strings_follow = false;
  bool every_entry_filtered = false;
  AcrossBlocks across = AcrossBlocks::No;
  BlockLooks looks;
};

struct ColumnFetchState {
  duckdb::BufferHandle& GetOrInsertHandle(const ColumnSegment& segment);

  template<typename T, typename Create>
  IRS_FORCE_INLINE T& GetOrCreateSegmentState(Create&& create) {
    if (!segment_state) {
      segment_state = create();
    }
    return utils::downCast<T>(*segment_state);
  }

  duckdb::BufferHandle handle;
  std::unique_ptr<SegmentScanState> segment_state;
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
  bool contested = false;
  uint8_t option = 0;
  ColumnTuning& tuning;
  CodecSet disabled;
  WriteRows rows;
  std::array<std::unique_ptr<State>, magic_enum::enum_count<StateId>()> states;
  bool has_sum = false;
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

struct FrameRuns {
  std::span<const uint32_t> ends;
  uint32_t first = 0;
  uint64_t begin = 0;
  uint64_t end = 0;
};

struct PickedRuns {
  uint32_t first = 0;
  duckdb::idx_t count = 0;
  std::span<const uint64_t> ended;
  std::span<const uint32_t> runs;
};

struct BlockEntries {
  uint32_t total = 0;
  uint32_t count = 0;
  uint32_t first_code = 0;
  bool complete = false;
};

struct DecompressionFunction {
  std::unique_ptr<SegmentScanState> (*init_scan)(const ColumnSegment& segment) =
    nullptr;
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
                 duckdb::TableFilterState& filter_state) = nullptr;
  void (*fetch_rows)(const ColumnSegment& segment, ColumnFetchState& state,
                     const duckdb::idx_t* rows, duckdb::idx_t count,
                     duckdb::Vector& result,
                     const duckdb::SelectionVector& result_sel,
                     duckdb::idx_t result_offset) = nullptr;
  void (*skip)(const ColumnSegment& segment, ColumnScanState& state,
               duckdb::idx_t skip_count) = nullptr;
  FrameRuns (*runs)(const ColumnSegment& segment, ColumnScanState& state,
                    duckdb::TableFilterState* filter_state,
                    bool few_rows) = nullptr;
  duckdb::idx_t (*filter_runs)(const ColumnSegment& segment,
                               ColumnScanState& state, const PickedRuns& picked,
                               duckdb::TableFilterState& filter_state,
                               duckdb::SelectionVector& passed) = nullptr;
  void (*run_values)(const ColumnSegment& segment, ColumnScanState& state,
                     const PickedRuns& picked, duckdb::Vector& result,
                     duckdb::idx_t at) = nullptr;
  BlockEntries (*entries)(const ColumnSegment& segment, ColumnScanState& state,
                          duckdb::TableFilterState* filter_state) = nullptr;
  void (*entry_values)(const ColumnSegment& segment, ColumnScanState& state,
                       uint32_t first, duckdb::idx_t count,
                       duckdb::Vector& result) = nullptr;
  void (*codes)(const ColumnSegment& segment, ColumnScanState& state,
                uint64_t row, duckdb::idx_t count, uint32_t* out) = nullptr;
  duckdb::InsertionOrderPreservingMap<std::string> (*get_segment_info)(
    const ColumnSegment& segment) = nullptr;
  uint64_t (*prefix_bytes)(duckdb::const_data_ptr_t base,
                           uint64_t size) noexcept = nullptr;
  duckdb::FileRange (*codes_range)(duckdb::const_data_ptr_t base, uint64_t size,
                                   uint64_t rows,
                                   duckdb::CompressionType codec) = nullptr;
  CompressionValidity validity = CompressionValidity::RequiresValidity;
  bool filters_only_selected = false;
};

using OutputFunctions = std::array<const DecompressionFunction*,
                                   magic_enum::enum_count<ColumnOutput>() - 1>;

template<typename TableOf>
consteval OutputFunctions TablesOf(TableOf table_of) {
  return [&]<size_t... I>(std::index_sequence<I...>) {
    return OutputFunctions{
      table_of.template operator()<static_cast<ColumnOutput>(I + 1)>()...};
  }(std::make_index_sequence<std::tuple_size_v<OutputFunctions>>{});
}

struct Codec {
  const DecompressionFunction& Functions(ColumnOutput output) const noexcept {
    if (output == ColumnOutput::Values) {
      return decompression;
    }
    const auto* functions = outputs[std::to_underlying(output) - 1];
    SDB_ASSERT(functions);
    return *functions;
  }

  duckdb::CompressionType type =
    duckdb::CompressionType::COMPRESSION_UNCOMPRESSED;
  CompressionFunctions compression;
  const DecompressionFunction& decompression;
  OutputFunctions outputs{};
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

}  // namespace irs::codecs
