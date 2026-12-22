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

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <iresearch/common/helper.hpp>
#include <iresearch/common/numeric_utils.hpp>
#include <iresearch/common/typedefs.hpp>
#include <iresearch/common/vector_size.hpp>
#include <iresearch/storage/storage_info.hpp>
#include <type_traits>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs::codecs {

template<duckdb::CompressionType kCodec, auto kAnalyze, auto kCompress>
struct Sampled {
  static double Analyze(ColumnDataCheckpointData& data, double) {
    if (data.rows.count == 0) {
      return kNoScore;
    }
    return ScoreOfBytes(kAnalyze(data), data);
  }

  static bool Compress(const Codec& codec, ColumnDataCheckpointData& data) {
    if (data.rows.count == 0) {
      return false;
    }
    data.tuning.hints[CodecIndex(kCodec)].score =
      ScoreOfBytes(kCompress(codec, data), data);
    return true;
  }
};

template<duckdb::CompressionType kCodec, auto kAnalyze, auto kCompress>
inline constexpr CompressionFunction kSampled{
  .analyze = Sampled<kCodec, kAnalyze, kCompress>::Analyze,
  .compress = Sampled<kCodec, kAnalyze, kCompress>::Compress,
};

}  // namespace irs::codecs
namespace irs::codecs::alp {

inline constexpr uint32_t kVectorSize = 1024;
inline constexpr uint32_t kMetadataPointerSize = sizeof(uint32_t);
inline constexpr uint32_t kExceptionsCountSize = sizeof(uint16_t);
inline constexpr uint32_t kExceptionPositionSize = sizeof(uint16_t);
inline constexpr uint8_t kMaxWordBitWidth = 57;
inline constexpr uint32_t kWordReach = sizeof(uint64_t) - 1;
inline constexpr uint32_t kRowGroupSamples = 8;
inline constexpr uint16_t kSamplesPerVector = 32;
inline constexpr uint32_t kRowGroupSamplesJump =
  (DEFAULT_ROW_GROUP_SIZE / kRowGroupSamples) / STANDARD_VECTOR_SIZE;
inline constexpr double kCompactBlockThreshold = 0.80;
inline constexpr duckdb::idx_t kSamplingEarlyExitThreshold = 2;
inline constexpr double kEncodingUpperLimit = 9223372036854774784.0;
inline constexpr size_t kMaxCombinations = 5;

inline constexpr int64_t kFactArr[] = {
  1,
  10,
  100,
  1000,
  10000,
  100000,
  1000000,
  10000000,
  100000000,
  1000000000,
  10000000000,
  100000000000,
  1000000000000,
  10000000000000,
  100000000000000,
  1000000000000000,
  10000000000000000,
  100000000000000000,
  1000000000000000000,
};

template<typename T>
struct AlpTypedConstants;

template<>
struct AlpTypedConstants<float> {
  static constexpr float kMagicNumber = 12582912.0F;
  static constexpr uint8_t kMaxExponent = 10;
  static constexpr float kExpArr[] = {
    1.0F,         10.0F,         100.0F,         1000.0F,
    10000.0F,     100000.0F,     1000000.0F,     10000000.0F,
    100000000.0F, 1000000000.0F, 10000000000.0F,
  };
  static constexpr float kFracArr[] = {
    1.0F,      0.1F,       0.01F,       0.001F,       0.0001F,       0.00001F,
    0.000001F, 0.0000001F, 0.00000001F, 0.000000001F, 0.0000000001F,
  };
};

template<>
struct AlpTypedConstants<double> {
  static constexpr double kMagicNumber = 6755399441055744.0;
  static constexpr uint8_t kMaxExponent = 18;
  static constexpr double kExpArr[] = {
    1.0,
    10.0,
    100.0,
    1000.0,
    10000.0,
    100000.0,
    1000000.0,
    10000000.0,
    100000000.0,
    1000000000.0,
    10000000000.0,
    100000000000.0,
    1000000000000.0,
    10000000000000.0,
    100000000000000.0,
    1000000000000000.0,
    10000000000000000.0,
    100000000000000000.0,
    1000000000000000000.0,
    10000000000000000000.0,
    100000000000000000000.0,
    1000000000000000000000.0,
    10000000000000000000000.0,
    100000000000000000000000.0,
  };
  static constexpr double kFracArr[] = {
    1.0,
    0.1,
    0.01,
    0.001,
    0.0001,
    0.00001,
    0.000001,
    0.0000001,
    0.00000001,
    0.000000001,
    0.0000000001,
    0.00000000001,
    0.000000000001,
    0.0000000000001,
    0.00000000000001,
    0.000000000000001,
    0.0000000000000001,
    0.00000000000000001,
    0.000000000000000001,
    0.0000000000000000001,
    0.00000000000000000001,
  };
};

template<typename T>
using ExactType =
  std::conditional_t<std::is_same_v<T, double>, uint64_t, uint32_t>;

struct SamplingParameters {
  uint32_t n_lookup_values = 0;
  uint32_t n_sampled_increments = 0;
  uint32_t n_sampled_values = 0;
};

template<typename T>
IRS_FORCE_INLINE T PackedValue(duckdb::const_data_ptr_t packed,
                               duckdb::idx_t index, uint8_t bit_width) {
  if (!bit_width) {
    return T{0};
  }
  const duckdb::idx_t first_bit = index * bit_width;
  const uint64_t mask = ~uint64_t{0} >> (64 - bit_width);
  if (bit_width <= kMaxWordBitWidth) {
    const duckdb::idx_t end_byte = (first_bit + bit_width + 7) / 8;
    const auto word =
      duckdb::LoadLE<uint64_t>(packed + end_byte - sizeof(uint64_t));
    return static_cast<T>((word >> (64 - (end_byte * 8 - first_bit))) & mask);
  }
  const auto* first_byte = packed + first_bit / 8;
  const auto shift = first_bit % 8;
  const auto low = duckdb::LoadLE<uint64_t>(first_byte) >> shift;
  const auto high =
    uint64_t{duckdb::Load<uint8_t>(first_byte + sizeof(uint64_t))}
    << 1 << (63 - shift);
  return static_cast<T>((low | high) & mask);
}

inline SamplingParameters GetSamplingParameters(
  duckdb::idx_t current_vector_n_values) {
  const auto n_lookup_values = duckdb::NumericCast<uint32_t>(
    std::min<duckdb::idx_t>(current_vector_n_values, kVectorSize));
  const auto n_sampled_increments = std::max<uint32_t>(
    1, duckdb::ExactNumericCast<uint32_t>(
         std::ceil(static_cast<double>(n_lookup_values) / kSamplesPerVector)));
  const auto n_sampled_values = duckdb::ExactNumericCast<uint32_t>(
    std::ceil(static_cast<double>(n_lookup_values) / n_sampled_increments));
  SDB_ASSERT(n_sampled_values <= kSamplesPerVector);
  return {
    .n_lookup_values = n_lookup_values,
    .n_sampled_increments = n_sampled_increments,
    .n_sampled_values = n_sampled_values,
  };
}

inline bool MustSkipSamplingFromCurrentVector(
  duckdb::idx_t vectors_count, duckdb::idx_t vectors_sampled_count,
  duckdb::idx_t current_vector_n_values) {
  if (vectors_count % kRowGroupSamplesJump) {
    return true;
  }
  return current_vector_n_values < kSamplesPerVector && vectors_sampled_count;
}

template<typename T>
void FindAndReplaceNullsInVector(T* input_vector,
                                 const uint16_t* vector_null_positions,
                                 duckdb::idx_t values_count,
                                 duckdb::idx_t nulls_count) {
  if (!nulls_count) {
    return;
  }
  T a_non_null_value{};
  duckdb::idx_t null_idx = 0;
  for (duckdb::idx_t i = 0; i < values_count; ++i) {
    if (null_idx < nulls_count && vector_null_positions[null_idx] == i) {
      ++null_idx;
      continue;
    }
    a_non_null_value = input_vector[i];
    break;
  }
  for (duckdb::idx_t i = 0; i < nulls_count; ++i) {
    input_vector[vector_null_positions[i]] = a_non_null_value;
  }
}

}  // namespace irs::codecs::alp
