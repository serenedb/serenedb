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

#include "iresearch/formats/column/codecs/registry.hpp"

#include <iterator>

#include "iresearch/formats/column/codecs/bytes/lz4.hpp"
#include "iresearch/formats/column/codecs/bytes/zstd.hpp"
#include "iresearch/formats/column/codecs/bytes/zxc.hpp"
#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/system_compiler.hpp"

namespace irs::codecs {
namespace {

using duckdb::PhysicalType;
using enum duckdb::CompressionType;

const Codec* TextCodecOf(duckdb::CompressionType type) {
  static constexpr const Codec* kText[] = {
    nullptr,           &kLz4Codec,
    &kZstdCodec,       &kFsstFrontCodec,
    &kZxcCodec,        &kFsstPlusCodec,
    &kOnPairCodec,     &kFsst12FrontCodec,
    nullptr,           &kDictLz4Codec,
    &kDictZstdCodec,   &kDictFsstFrontCodec,
    &kDictZxcCodec,    &kDictFsstPlusCodec,
    &kDictOnPairCodec, &kDictFsst12FrontCodec,
  };
  static_assert(std::size(kText) == kTextShapeForms);
  const auto index = FormIndex(type);
  if (index >= std::size(kText)) {
    return nullptr;
  }
  SDB_ASSERT(!kText[index] || kText[index]->type == type);
  return kText[index];
}

}  // namespace

const Codec* GetCodec(duckdb::CompressionType type, PhysicalType physical) {
  switch (type) {
    case COMPRESSION_AUTO:
      return nullptr;
    case COMPRESSION_UNCOMPRESSED:
      return UncompressedCodec(physical);
    case COMPRESSION_ALP:
      return AlpCodec(physical);
    case COMPRESSION_ALPRD:
      return AlpRdCodec(physical);
    case COMPRESSION_ROARING:
      return RoaringCodec(physical);
    case COMPRESSION_CONSTANT:
      return ConstantCodec(physical);
    case COMPRESSION_EMPTY:
      return EmptyCodec(physical);
    case COMPRESSION_BEST_SPEED:
    case COMPRESSION_BEST_SIZE:
      return PresetCodec(type, physical);
    default:
      break;
  }
  if (!IsForm(type)) {
    return nullptr;
  }
  if (physical == PhysicalType::VARCHAR) {
    return TextCodecOf(type);
  }
  return IsNumeric(type) ? NumericCodecOf(ShapeOf(type), LeafOf(type), physical)
                         : nullptr;
}

bool Writes(duckdb::CompressionType type, PhysicalType physical) noexcept {
  return type != COMPRESSION_CONSTANT && type != COMPRESSION_EMPTY &&
         GetCodec(type, physical);
}

uint8_t MaxLevel(duckdb::CompressionType type) noexcept {
  if (!IsForm(type)) {
    return 0;
  }
  switch (LeafOf(type)) {
    case ByteCodec::Lz4:
      return Lz4::kMaxLevel;
    case ByteCodec::Zstd:
      return Zstd::kMaxLevel;
    case ByteCodec::Zxc:
      return Zxc::kMaxLevel;
    case ByteCodec::None:
    case ByteCodec::Fsst:
    case ByteCodec::FsstPlus:
    case ByteCodec::OnPair:
    case ByteCodec::Fsst12:
      return 0;
  }
  SDB_UNREACHABLE();
}

}  // namespace irs::codecs
