//===----------------------------------------------------------------------===//
//                         DuckDB
//
// avro_binary.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/common/serializer/encoding_util.hpp"
#include <vector>
#include "iresearch/formats/block_codecs.hpp"
#include "iresearch/formats/byte_cursor.hpp"

#include <string_view>

#include <bit>

namespace duckdb {

static constexpr idx_t AVRO_SYNC_SIZE = 16;
static constexpr idx_t AVRO_MAGIC_SIZE = 4;
static constexpr char AVRO_MAGIC[AVRO_MAGIC_SIZE] = {'O', 'b', 'j', 1};
static constexpr idx_t AVRO_MAX_VARINT_SIZE = EncodingUtil::MaxLEB128Size<uint64_t>();
static constexpr idx_t AVRO_PADDING = 64;

std::optional<BlockCodec> AvroCodecFromName(std::string_view name);
std::string_view AvroCodecName(std::optional<BlockCodec> codec);

inline bool AvroReadLong(const char *&pos, int64_t &value) {
	auto at = const_data_ptr_cast(pos);
	uint64_t raw;
	if (!TryReadPaddedVarint(at, raw)) {
		return false;
	}
	pos = const_char_ptr_cast(at);
	value = EncodingUtil::ZigZagDecode(raw);
	return true;
}

inline bool AvroReadBlockHeader(const char *&pos, const char *limit, int64_t &count, int64_t &size) {
	return AvroReadLong(pos, count) && pos <= limit && AvroReadLong(pos, size) && pos <= limit;
}

inline idx_t AvroWriteLong(int64_t value, data_ptr_t out) {
	return EncodingUtil::EncodeUnsignedLEB128(out, EncodingUtil::ZigZagEncode(value));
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

bool AvroParseHeader(const char *data, idx_t size, AvroHeader &header);
void AvroWriteHeader(const std::vector<AvroMetadataEntry> &metadata, const char *sync, std::string &out);

class AvroDecompressor {
public:
	explicit AvroDecompressor(irs::TrackedAllocator<> allocator);

	idx_t Decompress(BlockCodec codec, const char *data, idx_t size, AllocatedData &out);

private:
	irs::TrackedAllocator<> allocator;
	BlockDecompressor decompressor;
};

class AvroCompressor {
public:
	AvroCompressor(std::optional<BlockCodec> codec, int level);

	idx_t MaxCompressedSize(idx_t size);
	idx_t Compress(const char *data, idx_t size, data_ptr_t out, idx_t capacity);

private:
	const std::optional<BlockCodec> codec;
	std::unique_ptr<BlockCompressor> compressor;
};

} // namespace duckdb
