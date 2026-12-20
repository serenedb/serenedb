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

#include <absl/base/optimization.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <iresearch/common/constants.hpp>
#include <iresearch/common/helper.hpp>
#include <iresearch/common/numeric_utils.hpp>
#include <iresearch/common/operator/comparison_operators.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/vector_iterator.hpp>
#include <iresearch/planner/filter/zonemap_checker.hpp>
#include <iresearch/planner/table_filter_state.hpp>
#include <iresearch/storage/statistics/numeric_stats.hpp>
#include <iresearch/storage/statistics/stats_writer.hpp>
#include <limits>
#include <memory>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/numeric/alp_algorithm.tpp"
#include "iresearch/formats/column/codecs/numeric/alp_primitives.hpp"
#include "iresearch/formats/column/codecs/numeric/alp_scan.tpp"
#include "iresearch/formats/column/codecs/numeric_axis.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/packed_block.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs::codecs {
namespace {

using alp::kExceptionPositionSize;
using alp::kExceptionsCountSize;
using alp::kMetadataPointerSize;
using alp::kVectorSize;
using duckdb::idx_t;

constexpr uint8_t kUncompressedModeSentinel =
  std::numeric_limits<uint8_t>::max();
constexpr uint32_t kExponentSize = sizeof(uint8_t);
constexpr uint32_t kFactorSize = sizeof(uint8_t);
constexpr uint32_t kBaseSize = sizeof(int64_t);
constexpr uint32_t kBitWidthSize = sizeof(uint8_t);
constexpr uint32_t kVectorHeaderSize = kExponentSize + kFactorSize +
                                       kExceptionsCountSize + kBaseSize +
                                       kBitWidthSize;
template<typename T>
constexpr uint8_t kMaxBitWidth = 8 * sizeof(T);

[[noreturn]] IRS_NO_INLINE void ThrowAlpVectorOutOfRange() {
  ThrowCorrupted("ALP", "vector exceeds its data range");
}

[[noreturn]] IRS_NO_INLINE void ThrowAlpExponentOutOfRange(
  uint8_t exponent, uint8_t max_exponent) {
  ThrowCorrupted("ALP", absl::StrCat("exponent ", exponent,
                                     " exceeds the maximum ", max_exponent));
}

[[noreturn]] IRS_NO_INLINE void ThrowAlpFactorOutOfRange(
  alp::Exponents exponents) {
  ThrowCorrupted("ALP", absl::StrCat("factor ", exponents.factor,
                                     " exceeds exponent ", exponents.exponent));
}

[[noreturn]] IRS_NO_INLINE void ThrowAlpExceptionCountOutOfRange(
  uint16_t exceptions_count, idx_t vector_size) {
  ThrowCorrupted("ALP", absl::StrCat("exception count ", exceptions_count,
                                     " exceeds vector size ", vector_size));
}

[[noreturn]] IRS_NO_INLINE void ThrowAlpBitWidthOutOfRange(
  uint8_t bit_width, uint8_t max_bit_width) {
  ThrowCorrupted(
    "ALP", absl::StrCat("bit width ", bit_width, " exceeds ", max_bit_width));
}

template<typename T>
struct AlpCompressionData {
  std::vector<alp::Exponents> candidates;
  alp::Exponents exponents;
  alp::Frame<int64_t> frame;
  idx_t exceptions_count = 0;
  int64_t integers[kVectorSize];
  uint16_t exceptions_positions[kVectorSize];
};

template<typename T>
constexpr idx_t UncompressedSize(idx_t vector_size) {
  return kExponentSize + sizeof(T) * vector_size;
}

template<typename T>
idx_t CompressedSize(const AlpCompressionData<T>& data, idx_t vector_size) {
  return kVectorHeaderSize +
         bitpack::PackedBytes(vector_size, data.frame.bits) +
         data.exceptions_count * (sizeof(T) + kExceptionPositionSize);
}

template<typename T>
void Compress(std::span<const T> values, std::span<const uint16_t> nulls,
              AlpCompressionData<T>& data) {
  data.exponents = alp::ChooseExponents<int64_t, T>(data.candidates, values);
  const auto encoded = alp::Encode<int64_t, T>(
    values, data.exponents, data.integers, data.exceptions_positions);
  for (const auto position : nulls) {
    data.integers[position] = encoded.substitute;
  }
  data.exceptions_count = encoded.exceptions;
  data.frame = alp::FrameOf<int64_t>({data.integers, values.size()});
}

template<typename T>
struct OffsetAxis
  : std::conditional_t<sizeof(T) == sizeof(uint32_t),
                       Axis<kMaxBitWidth<uint32_t>>,
                       Axis<kMaxBitWidth<uint32_t>, kMaxBitWidth<uint64_t>>> {
  static constexpr uint8_t Of(uint8_t bit_width) noexcept {
    return bit_width <= kMaxBitWidth<uint32_t> ? kMaxBitWidth<uint32_t>
                                               : kMaxBitWidth<uint64_t>;
  }

  template<uint8_t kBits, typename F>
  IRS_FORCE_INLINE static decltype(auto) Call(F&& f) {
    return std::forward<F>(f)
      .template operator()<std::conditional_t<kBits == kMaxBitWidth<uint32_t>,
                                              uint32_t, uint64_t>>();
  }
};

template<typename T>
struct AlpAnalyzeState {
  idx_t vectors_sampled_count = 0;
  idx_t total_values_count = 0;
  idx_t vectors_count = 0;
  std::vector<ScratchVector<T>> rowgroup_sample;
  std::vector<ScratchVector<T>> complete_vectors_sampled;
  AlpCompressionData<T> compression_data;
};

template<typename T>
void AlpSample(AlpAnalyzeState<T>& analyze_state, const duckdb::Vector& input) {
  const auto count = input.size();
  const bool must_skip_current_vector = alp::MustSkipSamplingFromCurrentVector(
    analyze_state.vectors_count, analyze_state.vectors_sampled_count, count);
  analyze_state.vectors_count += 1;
  analyze_state.total_values_count += count;
  if (must_skip_current_vector) {
    return;
  }

  const auto values = input.Values<T>();
  const auto sampling_params = alp::GetSamplingParameters(count);

  uint16_t current_vector_null_positions[kVectorSize];
  ScratchVector<T> current_vector_values(sampling_params.n_lookup_values);
  ScratchVector<T> current_vector_sample(sampling_params.n_sampled_values);

  idx_t nulls_idx = 0;
  if (!values.CanHaveNull()) {
    for (idx_t i = 0; i < sampling_params.n_lookup_values; ++i) {
      current_vector_values[i] = values.GetValueUnsafe(i);
    }
  } else {
    for (idx_t i = 0; i < sampling_params.n_lookup_values; ++i) {
      const auto entry = values[i];
      current_vector_values[i] = entry.GetValueUnsafe();
      current_vector_null_positions[nulls_idx] = static_cast<uint16_t>(i);
      nulls_idx += !entry.IsValid();
    }
    alp::FindAndReplaceNullsInVector<T>(
      current_vector_values.data(), current_vector_null_positions,
      sampling_params.n_lookup_values, nulls_idx);
  }

  idx_t sample_idx = 0;
  for (idx_t i = 0; i < sampling_params.n_lookup_values;
       i += sampling_params.n_sampled_increments) {
    current_vector_sample[sample_idx++] = current_vector_values[i];
  }
  SDB_ASSERT(sample_idx == sampling_params.n_sampled_values);

  analyze_state.complete_vectors_sampled.push_back(
    std::move(current_vector_values));
  analyze_state.rowgroup_sample.push_back(std::move(current_vector_sample));
  ++analyze_state.vectors_sampled_count;
}

template<typename T>
std::unique_ptr<AlpAnalyzeState<T>> AlpSampleRowGroup(
  std::span<const WriteChunk> chunks) {
  auto analyze_state = std::make_unique<AlpAnalyzeState<T>>();
  for (const auto& chunk : chunks) {
    AlpSample(*analyze_state, chunk.data);
  }
  analyze_state->compression_data.candidates =
    alp::FindCandidates<int64_t, T>(analyze_state->rowgroup_sample);
  return analyze_state;
}

template<typename T>
struct RowGroupSample final : State {
  static constexpr StateId kId = StateId::AlpSample;

  explicit RowGroupSample(ColumnDataCheckpointData& data)
    : state{AlpSampleRowGroup<T>(data.rows.chunks)} {}

  std::unique_ptr<AlpAnalyzeState<T>> state;
};

template<typename T>
idx_t AlpAnalyzeChunks(ColumnDataCheckpointData& data) {
  auto& analyze_state = *data.template Get<RowGroupSample<T>>().state;

  idx_t sampled_bytes = 0;
  idx_t sampled_values = 0;
  for (const auto& values : analyze_state.complete_vectors_sampled) {
    Compress<T>(values, {}, analyze_state.compression_data);
    sampled_bytes +=
      kMetadataPointerSize +
      std::min(CompressedSize(analyze_state.compression_data, values.size()),
               UncompressedSize<T>(values.size()));
    sampled_values += values.size();
  }
  SDB_ASSERT(sampled_values != 0);
  return kMetadataPointerSize +
         sampled_bytes * analyze_state.total_values_count / sampled_values;
}

template<typename T>
class AlpCompressionState {
 public:
  AlpCompressionState(const Codec& codec,
                      ColumnDataCheckpointData& checkpoint_data,
                      AlpAnalyzeState<T>& analyze_state)
    : _checkpoint_data{checkpoint_data}, _segment{codec, checkpoint_data.type} {
    _compression_data.candidates =
      std::move(analyze_state.compression_data.candidates);
  }

  void Append(const duckdb::Vector& input) {
    const auto values = input.Values<T>();
    idx_t values_left_in_data = input.size();
    idx_t offset_in_data = 0;
    while (values_left_in_data) {
      const auto values_to_fill_alp_input =
        std::min<idx_t>(kVectorSize - _vector_idx, values_left_in_data);
      if (!values.CanHaveNull()) {
        for (idx_t i = 0; i < values_to_fill_alp_input; ++i) {
          _input_vector[_vector_idx + i] =
            values.GetValueUnsafe(offset_in_data + i);
        }
      } else {
        for (idx_t i = 0; i < values_to_fill_alp_input; ++i) {
          const auto entry = values[offset_in_data + i];
          _vector_null_positions[_nulls_idx] =
            static_cast<uint16_t>(_vector_idx + i);
          _nulls_idx += !entry.IsValid();
          _input_vector[_vector_idx + i] = entry.GetValueUnsafe();
        }
      }
      offset_in_data += values_to_fill_alp_input;
      values_left_in_data -= values_to_fill_alp_input;
      _vector_idx += values_to_fill_alp_input;
      if (_vector_idx == kVectorSize) {
        CompressVector();
      }
    }
  }

  void Finalize() {
    if (_vector_idx) {
      CompressVector();
    }
    FlushSegment();
  }

  uint64_t Stored() const noexcept { return _segment.stored; }

 private:
  idx_t UsedSpace() const noexcept {
    return kMetadataPointerSize + _data_bytes_used;
  }

  bool HasEnoughSpace(idx_t vector_size) const noexcept {
    return duckdb::AlignValue(UsedSpace() + vector_size) <
           _metadata_offset - kMetadataPointerSize;
  }

  void CompressVector() {
    if (_nulls_idx) {
      alp::FindAndReplaceNullsInVector<T>(_input_vector, _vector_null_positions,
                                          _vector_idx, _nulls_idx);
    }
    Compress<T>({_input_vector, _vector_idx},
                {_vector_null_positions, _nulls_idx}, _compression_data);
    const idx_t uncompressed_size = UncompressedSize<T>(_vector_idx);
    const idx_t compressed_size =
      CompressedSize(_compression_data, _vector_idx);
    const bool should_compress = compressed_size < uncompressed_size;

    if (!HasEnoughSpace(std::min(compressed_size, uncompressed_size))) {
      FlushSegment();
    }

    if (_nulls_idx) {
      _stats_writer.SetHasNull();
    }
    if (_vector_idx != _nulls_idx) {
      _stats_writer.SetHasValid();
      for (idx_t i = 0; i < _vector_idx; ++i) {
        _stats_writer.UpdateMinMax(_input_vector[i]);
      }
    }
    _segment.count += _vector_idx;

    if (should_compress) {
      FlushCompressedVector();
    } else {
      FlushUncompressedVector();
    }
  }

  void FlushCompressedVector() {
    const auto& [candidates, exponents, frame, exceptions_count, integers,
                 exceptions_positions] = _compression_data;
    auto* data_ptr = _segment.Data() + UsedSpace();
    duckdb::Store<uint8_t>(exponents.exponent, data_ptr);
    data_ptr += kExponentSize;
    duckdb::Store<uint8_t>(exponents.factor, data_ptr);
    data_ptr += kFactorSize;
    duckdb::Store<uint16_t>(static_cast<uint16_t>(exceptions_count), data_ptr);
    data_ptr += kExceptionsCountSize;
    duckdb::Store<int64_t>(frame.base, data_ptr);
    data_ptr += kBaseSize;
    duckdb::Store<uint8_t>(frame.bits, data_ptr);
    data_ptr += kBitWidthSize;

    Resolve<OffsetAxis<T>>(frame.bits, [&]<typename Offset> IRS_FORCE_INLINE {
      Offset words[kVectorSize];
      for (idx_t i = 0; i < _vector_idx; ++i) {
        words[i] = static_cast<Offset>(integers[i]);
      }
      bitpack::PackBlock(words, _vector_idx, frame.bits,
                         static_cast<Offset>(frame.base), data_ptr);
    });
    data_ptr += bitpack::PackedBytes(_vector_idx, frame.bits);

    for (idx_t i = 0; i < exceptions_count; ++i) {
      duckdb::Store<T>(_input_vector[exceptions_positions[i]],
                       data_ptr + i * sizeof(T));
    }
    data_ptr += exceptions_count * sizeof(T);
    std::memcpy(data_ptr, exceptions_positions,
                exceptions_count * kExceptionPositionSize);

    _data_bytes_used += CompressedSize(_compression_data, _vector_idx);
    FlushVectorMetadata();
  }

  void FlushUncompressedVector() {
    auto* data_ptr = _segment.Data() + UsedSpace();
    duckdb::Store<uint8_t>(kUncompressedModeSentinel, data_ptr);
    data_ptr += kExponentSize;
    std::memcpy(data_ptr, _input_vector, sizeof(T) * _vector_idx);

    _data_bytes_used += UncompressedSize<T>(_vector_idx);
    FlushVectorMetadata();
  }

  void FlushVectorMetadata() {
    _metadata_offset -= kMetadataPointerSize;
    duckdb::Store<uint32_t>(_next_vector_byte_index_start,
                            _segment.Data() + _metadata_offset);
    _next_vector_byte_index_start = duckdb::NumericCast<uint32_t>(UsedSpace());
    _vector_idx = 0;
    _nulls_idx = 0;
  }

  void FlushSegment() {
    auto* dataptr = _segment.Data();
    const idx_t metadata_offset = duckdb::AlignValue(UsedSpace());
    SDB_ASSERT(metadata_offset <= _metadata_offset);
    const idx_t bytes_used_by_metadata = kBlockSize - _metadata_offset;
    idx_t total_segment_size = kBlockSize;

    const auto used_space_percentage =
      static_cast<float>(metadata_offset + bytes_used_by_metadata) /
      static_cast<float>(total_segment_size);
    if (used_space_percentage < alp::kCompactBlockThreshold) {
      std::memmove(dataptr + metadata_offset, dataptr + _metadata_offset,
                   bytes_used_by_metadata);
      total_segment_size = metadata_offset + bytes_used_by_metadata;
    }
    std::memset(dataptr + UsedSpace(), 0,
                total_segment_size - bytes_used_by_metadata - UsedSpace());
    duckdb::Store<uint32_t>(duckdb::NumericCast<uint32_t>(total_segment_size),
                            dataptr);

    _stats_writer.Merge(_segment.stats);
    _segment.Flush(_checkpoint_data, total_segment_size);
    _stats_writer.Clear();

    _data_bytes_used = 0;
    _metadata_offset = kBlockSize;
    _next_vector_byte_index_start = kMetadataPointerSize;
  }

  ColumnDataCheckpointData& _checkpoint_data;
  CompressedSegment _segment;
  duckdb::StatsWriter<T> _stats_writer;
  idx_t _vector_idx = 0;
  idx_t _nulls_idx = 0;
  idx_t _data_bytes_used = 0;
  idx_t _metadata_offset = kBlockSize;
  uint32_t _next_vector_byte_index_start = kMetadataPointerSize;
  T _input_vector[kVectorSize];
  uint16_t _vector_null_positions[kVectorSize];
  AlpCompressionData<T> _compression_data;
};

template<typename T>
uint64_t AlpCompressChunks(const Codec& codec,
                           ColumnDataCheckpointData& checkpoint_data) {
  AlpCompressionState<T> state{
    codec, checkpoint_data,
    *checkpoint_data.template Get<RowGroupSample<T>>().state};
  for (const auto& chunk : checkpoint_data.rows.chunks) {
    state.Append(chunk.data);
  }
  state.Finalize();
  return state.Stored();
}

template<typename T>
struct AlpVectorState {
  idx_t index = 0;
  T decoded_values[kVectorSize];
};

struct AlpVector {
  duckdb::const_data_ptr_t values = nullptr;
  duckdb::const_data_ptr_t packed = nullptr;
  duckdb::const_data_ptr_t exceptions = nullptr;
  duckdb::const_data_ptr_t positions = nullptr;
  int64_t base = 0;
  uint16_t size = 0;
  uint16_t exceptions_count = 0;
  alp::Exponents exponents;
  uint8_t bit_width = 0;
};

template<typename T>
[[noreturn]] IRS_NO_INLINE void ThrowAlpVector(const AlpVector& vector) {
  if (vector.exponents.exponent > alp::Decimals<T>::kMaxExponent) {
    ThrowAlpExponentOutOfRange(vector.exponents.exponent,
                               alp::Decimals<T>::kMaxExponent);
  }
  if (vector.exceptions_count > vector.size) {
    ThrowAlpExceptionCountOutOfRange(vector.exceptions_count, vector.size);
  }
  if (vector.exponents.factor > vector.exponents.exponent) {
    ThrowAlpFactorOutOfRange(vector.exponents);
  }
  if (vector.bit_width > kMaxBitWidth<T>) {
    ThrowAlpBitWidthOutOfRange(vector.bit_width, kMaxBitWidth<T>);
  }
  ThrowAlpVectorOutOfRange();
}

[[noreturn]] IRS_NO_INLINE void ThrowAlpExceptionPositionOutOfRange(
  const AlpVector& vector) {
  const auto* at = vector.positions;
  while (duckdb::Load<uint16_t>(at) < vector.size) {
    at += kExceptionPositionSize;
  }
  ThrowCorrupted("ALP",
                 absl::StrCat("exception position ", duckdb::Load<uint16_t>(at),
                              " is outside vector size ", vector.size));
}

template<typename T>
IRS_FORCE_INLINE AlpVector OpenVector(const alp::SegmentLayout& layout,
                                      idx_t vector_index, idx_t vector_size) {
  const auto bytes =
    alp::VectorBytes(layout, vector_index, kExponentSize, "ALP");
  const auto* at = bytes.data();
  AlpVector vector{
    .size = static_cast<uint16_t>(vector_size),
    .exponents = {.exponent = duckdb::Load<uint8_t>(at)},
  };
  if (vector.exponents.exponent == kUncompressedModeSentinel) {
    if (bytes.size() < UncompressedSize<T>(vector_size)) [[unlikely]] {
      ThrowAlpVectorOutOfRange();
    }
    vector.values = at + kExponentSize;
    return vector;
  }
  if (bytes.size() < kVectorHeaderSize) [[unlikely]] {
    ThrowAlpVectorOutOfRange();
  }
  at += kExponentSize;
  vector.exponents.factor = duckdb::Load<uint8_t>(at);
  at += kFactorSize;
  vector.exceptions_count = duckdb::Load<uint16_t>(at);
  at += kExceptionsCountSize;
  vector.base = duckdb::Load<int64_t>(at);
  at += kBaseSize;
  vector.bit_width = duckdb::Load<uint8_t>(at);
  at += kBitWidthSize;
  const idx_t packed_size = bitpack::PackedBytes(vector_size, vector.bit_width);
  const idx_t exceptions_size = vector.exceptions_count * sizeof(T);
  if (!(vector.exponents.exponent <= alp::Decimals<T>::kMaxExponent &&
        vector.exponents.factor <= vector.exponents.exponent &&
        vector.bit_width <= kMaxBitWidth<T> &&
        vector.exceptions_count <= vector_size &&
        kVectorHeaderSize + packed_size + exceptions_size +
            vector.exceptions_count * kExceptionPositionSize <=
          bytes.size())) [[unlikely]] {
    ThrowAlpVector<T>(vector);
  }
  vector.packed = at;
  vector.exceptions = at + packed_size;
  vector.positions = vector.exceptions + exceptions_size;
  return vector;
}

alp::SegmentLayout ReadAlpSegmentLayout(duckdb::const_data_ptr_t base,
                                        idx_t size, idx_t count) {
  return alp::ReadLayout(
    base, kMetadataPointerSize,
    alp::MetadataEnd(base, size, kMetadataPointerSize, "ALP"), count, "ALP");
}

template<typename T>
struct AlpScanState final : SegmentScanState {
  using Value = T;
  using Vector = AlpVector;
  using VectorState = AlpVectorState<T>;

  AlpScanState(duckdb::BufferHandle handle_p, const ColumnSegment& segment,
               std::unique_ptr<VectorState> vector_state_p = nullptr)
    : handle{std::move(handle_p)},
      count{segment.count},
      layout{ReadAlpSegmentLayout(handle.Ptr(), segment.size, count)},
      vector_state{std::move(vector_state_p)} {}

  duckdb::BufferHandle handle;
  idx_t count = 0;
  alp::SegmentLayout layout;
  idx_t total_value_count = 0;
  std::unique_ptr<VectorState> vector_state;
  std::unique_ptr<duckdb::BaseStatistics> filter_group_stats;
};

template<typename T>
IRS_FORCE_INLINE AlpVector OpenVector(const AlpScanState<T>& state,
                                      idx_t vector_index) {
  return OpenVector<T>(
    state.layout, vector_index,
    std::min<idx_t>(kVectorSize, state.count - vector_index * kVectorSize));
}

template<typename T>
T* ResultValues(const AlpScanState<T>&, duckdb::Vector& result) {
  return duckdb::FlatVector::GetDataMutable<T>(result);
}

template<typename T>
void Decompress(const AlpVector& vector, T* output) {
  Resolve<OffsetAxis<T>>(
    vector.bit_width, [&]<typename Offset> IRS_FORCE_INLINE {
      const alp::Decoder<T, Offset> decoder{vector.exponents, vector.base,
                                            vector.bit_width};
      ABSL_CACHELINE_ALIGNED Offset integers[kVectorSize];
      bitpack::UnpackBlock(vector.packed, vector.size, vector.bit_width,
                           decoder.Base(), integers);
      decoder.Decode(integers, vector.size, output);
    });
  if (!alp::PatchExceptions<T>(vector.positions, vector.exceptions,
                               vector.exceptions_count, {output, vector.size}))
    [[unlikely]] {
    ThrowAlpExceptionPositionOutOfRange(vector);
  }
}

template<typename T>
void LoadVector(AlpScanState<T>& state, T* value_buffer) {
  state.vector_state->index = 0;

  const idx_t vector_size =
    std::min<idx_t>(kVectorSize, state.count - state.total_value_count);
  const auto vector = OpenVector<T>(
    state.layout, state.total_value_count / kVectorSize, vector_size);
  if (vector.exponents.exponent == kUncompressedModeSentinel) {
    std::memcpy(value_buffer, vector.values, sizeof(T) * vector_size);
    return;
  }
  Decompress(vector, value_buffer);
}

template<typename T>
bool AlpVectorBounds(const AlpScanState<T>& scan_state, idx_t vector_idx,
                     idx_t vector_rows, T& minimum, T& maximum) {
  const auto vector = OpenVector<T>(scan_state.layout, vector_idx, vector_rows);
  if (vector.exponents.exponent == kUncompressedModeSentinel ||
      vector.bit_width >= sizeof(uint64_t) * 8) {
    return false;
  }

  const uint64_t packed_span = (uint64_t{1} << vector.bit_width) - 1;
  const auto most =
    static_cast<int64_t>(static_cast<uint64_t>(vector.base) + packed_span);
  if (vector.base > most) {
    return false;
  }
  minimum = alp::DecodeValue<T>(vector.base, vector.exponents);
  maximum = alp::DecodeValue<T>(most, vector.exponents);

  for (idx_t i = 0; i < vector.exceptions_count; ++i) {
    const T exception = duckdb::Load<T>(vector.exceptions + i * sizeof(T));
    if (duckdb::LessThan::Operation(exception, minimum)) {
      minimum = exception;
    }
    if (duckdb::GreaterThan::Operation(exception, maximum)) {
      maximum = exception;
    }
  }
  return true;
}

template<typename T>
void AlpFilter(const ColumnSegment& segment, ColumnScanState& state,
               idx_t vector_count, duckdb::Vector& result,
               duckdb::SelectionVector& sel, idx_t& sel_count,
               const duckdb::TableFilter&,
               duckdb::TableFilterState& filter_state) {
  auto& scan_state = state.scan_state->Cast<AlpScanState<T>>();
  const auto& checker =
    *filter_state.Cast<duckdb::ExpressionFilterState>().zonemap_checker;
  auto verdict = duckdb::FilterPropagateResult::NO_PRUNING_POSSIBLE;
  if (checker.IsFullyCompiled()) {
    if (!scan_state.filter_group_stats) {
      scan_state.filter_group_stats =
        duckdb::NumericStats::CreateEmpty(segment.type).ToUnique();
      scan_state.filter_group_stats->SetHasNoNullFast();
    }
    auto& group_stats = *scan_state.filter_group_stats;
    const idx_t total_rows = scan_state.count;
    idx_t vector_idx = scan_state.total_value_count / kVectorSize;
    idx_t offset_in_vector = scan_state.total_value_count % kVectorSize;
    idx_t remaining = vector_count;
    bool first = true;
    while (remaining) {
      const idx_t vector_rows =
        std::min<idx_t>(kVectorSize, total_rows - vector_idx * kVectorSize);
      auto group_verdict = duckdb::FilterPropagateResult::NO_PRUNING_POSSIBLE;
      T minimum{};
      T maximum{};
      if (AlpVectorBounds<T>(scan_state, vector_idx, vector_rows, minimum,
                             maximum)) {
        duckdb::NumericStats::SetMin<T>(group_stats, minimum);
        duckdb::NumericStats::SetMax<T>(group_stats, maximum);
        group_verdict = checker.Check(group_stats, nullptr);
      }
      if (first) {
        verdict = group_verdict;
        first = false;
      } else if (group_verdict != verdict) {
        verdict = duckdb::FilterPropagateResult::NO_PRUNING_POSSIBLE;
      }
      if (verdict == duckdb::FilterPropagateResult::NO_PRUNING_POSSIBLE) {
        break;
      }
      remaining -= std::min<idx_t>(remaining, vector_rows - offset_in_vector);
      ++vector_idx;
      offset_in_vector = 0;
    }
  }
  if (verdict == duckdb::FilterPropagateResult::FILTER_ALWAYS_FALSE ||
      verdict == duckdb::FilterPropagateResult::FILTER_FALSE_OR_NULL) {
    alp::SkipValues(scan_state, vector_count);
    sel_count = 0;
    return;
  }
  alp::Scan<AlpScanState<T>>(segment, state, vector_count, result, 0,
                             duckdb::ScanVectorType::SCAN_FLAT_VECTOR);
  duckdb::FlatVector::SetSize(result, duckdb::count_t(vector_count));
  if (verdict == duckdb::FilterPropagateResult::FILTER_ALWAYS_TRUE) {
    return;
  }
  FilterRows(sel, result, filter_state, vector_count, sel_count);
}

template<typename T>
IRS_FORCE_INLINE T ValueAt(const AlpScanState<T>&, const AlpVector& vector,
                           idx_t index) {
  if (vector.exponents.exponent == kUncompressedModeSentinel) {
    return duckdb::Load<T>(vector.values + index * sizeof(T));
  }
  if (vector.exceptions_count) {
    const auto position_at = [&](idx_t i) {
      return duckdb::Load<uint16_t>(vector.positions +
                                    i * kExceptionPositionSize);
    };
    const auto found =
      PartitionIndex(0, vector.exceptions_count,
                     [&](size_t i) { return position_at(i) < index; });
    if (found < vector.exceptions_count && position_at(found) == index) {
      return duckdb::Load<T>(vector.exceptions + found * sizeof(T));
    }
  }
  static_assert(kMetadataPointerSize + kVectorHeaderSize >=
                bitpack::kValueReach);
  const auto offset = Resolve<OffsetAxis<T>>(
    vector.bit_width, [&]<typename Offset> IRS_FORCE_INLINE -> uint64_t {
      return bitpack::BlockValue<Offset>(vector.packed, vector.size,
                                         vector.bit_width, index);
    });
  return alp::DecodeValue<T>(
    static_cast<int64_t>(static_cast<uint64_t>(vector.base) + offset),
    vector.exponents);
}

template<typename T>
constexpr DecompressionFunction kDecompression{
  .init_scan = alp::InitScan<AlpScanState<T>>,
  .scan = alp::Scan<AlpScanState<T>>,
  .select = alp::Select<AlpScanState<T>>,
  .filter = AlpFilter<T>,
  .fetch_rows = alp::FetchRows<AlpScanState<T>>,
  .skip = alp::Skip<AlpScanState<T>>,
};

template<typename T>
constexpr Codec kCodec{
  .type = duckdb::CompressionType::COMPRESSION_ALP,
  .compression = {&kSampled<duckdb::CompressionType::COMPRESSION_ALP,
                            AlpAnalyzeChunks<T>, AlpCompressChunks<T>>,
                  1},
  .decompression = kDecompression<T>,
};

}  // namespace

const Codec* AlpCodec(duckdb::PhysicalType physical) {
  return Resolve<NumericAxis>(physical, [&]<typename T>() -> const Codec* {
    if constexpr (std::is_floating_point_v<T>) {
      return &kCodec<T>;
    } else {
      return nullptr;
    }
  });
}

}  // namespace irs::codecs
