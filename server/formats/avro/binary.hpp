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

#include <bit>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/utils/compression/block_codecs.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/serializer/byte_cursor.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"

namespace duckdb {

static constexpr idx_t AVRO_SYNC_SIZE = 16;
static constexpr idx_t AVRO_MAGIC_SIZE = 4;
static constexpr char AVRO_MAGIC[AVRO_MAGIC_SIZE] = {'O', 'b', 'j', 1};
static constexpr idx_t AVRO_MAX_VARINT_SIZE =
  EncodingUtil::MaxLEB128Size<uint64_t>();
static constexpr idx_t AVRO_PADDING = 64;

std::optional<BlockCodec> AvroCodecFromName(std::string_view name);
std::string_view AvroCodecName(std::optional<BlockCodec> codec);

inline bool AvroReadLong(const char*& pos, int64_t& value) {
  auto at = const_data_ptr_cast(pos);
  uint64_t raw;
  if (!TryReadPaddedVarint(at, raw)) {
    return false;
  }
  pos = const_char_ptr_cast(at);
  value = EncodingUtil::ZigZagDecode(raw);
  return true;
}

inline bool AvroReadBlockHeader(const char*& pos, const char* limit,
                                int64_t& count, int64_t& size) {
  return AvroReadLong(pos, count) && pos <= limit && AvroReadLong(pos, size) &&
         pos <= limit;
}

inline idx_t AvroWriteLong(int64_t value, data_ptr_t out) {
  return EncodingUtil::EncodeUnsignedLEB128(out,
                                            EncodingUtil::ZigZagEncode(value));
}

inline idx_t AvroLongSize(int64_t value) {
  return EncodingUtil::LEB128Size(EncodingUtil::ZigZagEncode(value));
}

struct AvroMetadataEntry {
  std::string key;
  std::string value;
};

struct AvroHeader {
  std::vector<AvroMetadataEntry> metadata;
  std::string schema;
  std::optional<BlockCodec> codec;
  char sync[AVRO_SYNC_SIZE] = {};
  idx_t size = 0;
};

bool AvroParseHeader(const char* data, idx_t size, AvroHeader& header);
void AvroWriteHeader(std::span<const AvroMetadataEntry> metadata,
                     const char* sync, std::string& out);

class AvroDecompressor {
 public:
  explicit AvroDecompressor(Allocator& allocator_p) : allocator(allocator_p) {}

  idx_t Decompress(BlockCodec codec, const char* data, idx_t size,
                   AllocatedData& out);

 private:
  Allocator& allocator;
  BlockDecompressor decompressor;
};

class AvroCompressor {
 public:
  AvroCompressor(std::optional<BlockCodec> codec, int level);

  idx_t MaxCompressedSize(idx_t size);
  idx_t Compress(const char* data, idx_t size, data_ptr_t out, idx_t capacity);

 private:
  const std::optional<BlockCodec> codec;
  std::unique_ptr<BlockCompressor> compressor;
};

}  // namespace duckdb
