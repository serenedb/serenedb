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
#include <bitset>
#include <cstddef>
#include <cstdint>
#include <duckdb/common/enums/compression_type.hpp>
#include <magic_enum/magic_enum.hpp>
#include <utility>

namespace irs::codecs {

using CodecSet = std::bitset<std::to_underlying(
  duckdb::CompressionType::COMPRESSION_SERENEDB_COUNT)>;

enum class Shape : uint8_t {
  Plain,
  Dictionary,
  Delta,
  Runs,
};

inline constexpr size_t kShapeCount = magic_enum::enum_count<Shape>();

enum class ByteCodec : uint8_t {
  None,
  Lz4,
  Zstd,
  Fsst,
  Zxc,
  FsstPlus,
  OnPair,
  Fsst12,
};

inline constexpr size_t kByteCodecCount = magic_enum::enum_count<ByteCodec>();

inline constexpr size_t kTextShapeCount =
  std::to_underlying(Shape::Dictionary) + 1;
inline constexpr size_t kTextShapeForms = kTextShapeCount * kByteCodecCount;
inline constexpr size_t kNumericLeafCount =
  std::to_underlying(ByteCodec::Zstd) + 1;

inline constexpr duckdb::CompressionType kCodecTypes[] = {
  duckdb::CompressionType::COMPRESSION_AUTO,
  duckdb::CompressionType::COMPRESSION_UNCOMPRESSED,
  duckdb::CompressionType::COMPRESSION_ALP,
  duckdb::CompressionType::COMPRESSION_ALPRD,
  duckdb::CompressionType::COMPRESSION_ROARING,
  duckdb::CompressionType::COMPRESSION_CONSTANT,
  duckdb::CompressionType::COMPRESSION_EMPTY,
  duckdb::CompressionType::COMPRESSION_BEST_SPEED,
  duckdb::CompressionType::COMPRESSION_BEST_SIZE,
  duckdb::CompressionType::COMPRESSION_BITPACKING,
  duckdb::CompressionType::COMPRESSION_LZ4,
  duckdb::CompressionType::COMPRESSION_ZSTD,
  duckdb::CompressionType::COMPRESSION_FSST,
  duckdb::CompressionType::COMPRESSION_ZXC,
  duckdb::CompressionType::COMPRESSION_COL_FSST_PLUS,
  duckdb::CompressionType::COMPRESSION_COL_ONPAIR,
  duckdb::CompressionType::COMPRESSION_COL_FSST12,
  duckdb::CompressionType::COMPRESSION_COL_DICT,
  duckdb::CompressionType::COMPRESSION_DICT_LZ4,
  duckdb::CompressionType::COMPRESSION_DICT_ZSTD,
  duckdb::CompressionType::COMPRESSION_DICT_FSST,
  duckdb::CompressionType::COMPRESSION_DICT_ZXC,
  duckdb::CompressionType::COMPRESSION_COL_DICT_FSST_PLUS,
  duckdb::CompressionType::COMPRESSION_COL_DICT_ONPAIR,
  duckdb::CompressionType::COMPRESSION_COL_DICT_FSST12,
  duckdb::CompressionType::COMPRESSION_COL_DELTA,
  duckdb::CompressionType::COMPRESSION_COL_DELTA_LZ4,
  duckdb::CompressionType::COMPRESSION_COL_DELTA_ZSTD,
  duckdb::CompressionType::COMPRESSION_RLE,
  duckdb::CompressionType::COMPRESSION_COL_RLE_LZ4,
  duckdb::CompressionType::COMPRESSION_COL_RLE_ZSTD,
};

inline constexpr size_t kCodecCount = std::size(kCodecTypes);

inline constexpr auto kCodecIndex = [] {
  std::array<uint8_t, size_t{1} << (8 * sizeof(duckdb::CompressionType))>
    index{};
  index.fill(static_cast<uint8_t>(kCodecCount));
  for (size_t i = 0; i < kCodecCount; ++i) {
    index[std::to_underlying(kCodecTypes[i])] = static_cast<uint8_t>(i);
  }
  return index;
}();

constexpr size_t CodecIndex(duckdb::CompressionType type) noexcept {
  return kCodecIndex[std::to_underlying(type)];
}

constexpr bool IsCodec(duckdb::CompressionType type) noexcept {
  return CodecIndex(type) != kCodecCount;
}

inline constexpr size_t kFirstForm =
  CodecIndex(duckdb::CompressionType::COMPRESSION_BITPACKING);

constexpr bool IsForm(duckdb::CompressionType type) noexcept {
  const auto index = CodecIndex(type);
  return index >= kFirstForm && index < kCodecCount;
}

constexpr size_t FormIndex(duckdb::CompressionType type) noexcept {
  return CodecIndex(type) - kFirstForm;
}

constexpr duckdb::CompressionType CodecOf(Shape shape,
                                          ByteCodec leaf) noexcept {
  const size_t s = std::to_underlying(shape);
  const size_t l = std::to_underlying(leaf);
  const size_t index =
    s < kTextShapeCount
      ? s * kByteCodecCount + l
      : kTextShapeForms + (s - kTextShapeCount) * kNumericLeafCount + l;
  return kCodecTypes[kFirstForm + index];
}

constexpr Shape ShapeOf(duckdb::CompressionType type) noexcept {
  const auto index = FormIndex(type);
  return static_cast<Shape>(index < kTextShapeForms
                              ? index / kByteCodecCount
                              : kTextShapeCount + (index - kTextShapeForms) /
                                                    kNumericLeafCount);
}

constexpr ByteCodec LeafOf(duckdb::CompressionType type) noexcept {
  const auto index = FormIndex(type);
  return static_cast<ByteCodec>(
    index < kTextShapeForms ? index % kByteCodecCount
                            : (index - kTextShapeForms) % kNumericLeafCount);
}

constexpr bool IsText(duckdb::CompressionType type) noexcept {
  return IsForm(type) && FormIndex(type) < kTextShapeForms &&
         LeafOf(type) != ByteCodec::None;
}

constexpr bool IsNumeric(duckdb::CompressionType type) noexcept {
  return IsForm(type) && std::to_underlying(LeafOf(type)) < kNumericLeafCount;
}

constexpr bool Sorted(ByteCodec leaf) noexcept {
  return leaf == ByteCodec::Fsst || leaf == ByteCodec::FsstPlus ||
         leaf == ByteCodec::OnPair || leaf == ByteCodec::Fsst12;
}

static_assert([] {
  for (size_t i = 0; i < kCodecCount; ++i) {
    if (CodecIndex(kCodecTypes[i]) != i) {
      return false;
    }
  }
  return true;
}());
static_assert(CodecOf(Shape::Dictionary, ByteCodec::Fsst12) ==
              duckdb::CompressionType::COMPRESSION_COL_DICT_FSST12);
static_assert(CodecOf(Shape::Delta, ByteCodec::None) ==
              duckdb::CompressionType::COMPRESSION_COL_DELTA);
static_assert(CodecIndex(CodecOf(Shape::Runs, ByteCodec::Zstd)) + 1 ==
              kCodecCount);

}  // namespace irs::codecs
