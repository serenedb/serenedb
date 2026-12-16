#include "iresearch/avro/avro_binary.hpp"

#include "iresearch/formats/byte_cursor.hpp"
#include "iresearch/common/bswap.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/common/numeric_utils.hpp"

#include <absl/base/attributes.h>

#define ZLIB_CONST
#include <zlib.h>

namespace duckdb {

namespace {

struct AvroHeaderErrors {
	[[noreturn]] static void Throw(const char *) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT), ERR_MSG("Avro file header has an invalid number"));
	}
};

using HeaderCursor = ByteCursor<AvroHeaderErrors>;

int64_t ReadHeaderLong(HeaderCursor &reader) {
	return EncodingUtil::ZigZagDecode(reader.ReadVarint());
}

std::string_view ReadHeaderBytes(HeaderCursor &reader ABSL_ATTRIBUTE_LIFETIME_BOUND) {
	const auto length = ReadHeaderLong(reader);
	if (length < 0) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT), ERR_MSG("Avro file header has a negative length"));
	}
	return reader.ReadBytes(static_cast<uint64_t>(length));
}

void AppendLong(std::string &out, int64_t value) {
	uint8_t bytes[AVRO_MAX_VARINT_SIZE];
	const idx_t size = AvroWriteLong(value, bytes);
	out.append(const_char_ptr_cast(bytes), size);
}

void AppendBytes(std::string &out, std::string_view value) {
	AppendLong(out, NumericCast<int64_t>(value.size()));
	out += value;
}

uint32_t LoadBigEndian(const char *data) {
	return BSwapIfLE(Load<uint32_t>(const_data_ptr_cast(data)));
}

void StoreBigEndian(uint32_t value, data_ptr_t out) {
	Store<uint32_t>(BSwapIfLE(value), out);
}

[[noreturn]] void ThrowCorrupt(BlockCodec codec, std::string_view detail) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
	                ERR_MSG("Avro ", AvroCodecName(codec), " block is corrupt: ", detail));
}

} // namespace

std::optional<BlockCodec> AvroCodecFromName(std::string_view name) {
	if (name == "null") {
		return std::nullopt;
	}
	if (name == "deflate") {
		return BlockCodec::DEFLATE;
	}
	if (name == "snappy") {
		return BlockCodec::SNAPPY;
	}
	if (name == "zstandard") {
		return BlockCodec::ZSTD;
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("Unknown codec ", name, ", the supported codecs are null, deflate, snappy and zstandard"));
}

std::string_view AvroCodecName(std::optional<BlockCodec> codec) {
	if (!codec) {
		return "null";
	}
	switch (*codec) {
	case BlockCodec::DEFLATE:
		return "deflate";
	case BlockCodec::SNAPPY:
		return "snappy";
	case BlockCodec::ZSTD:
		return "zstandard";
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Avro has no codec for this block codec"));
	}
}

bool AvroParseHeader(const char *data, idx_t size, AvroHeader &header) {
	if (memcmp(data, AVRO_MAGIC, MinValue(size, AVRO_MAGIC_SIZE)) != 0) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT), ERR_MSG("Incorrect Avro container file magic number"));
	}
	if (size < AVRO_MAGIC_SIZE) {
		return false;
	}
	HeaderCursor reader(const_data_ptr_cast(data + AVRO_MAGIC_SIZE), size - AVRO_MAGIC_SIZE);
	header.metadata.clear();
	try {
		while (true) {
			auto count = ReadHeaderLong(reader);
			if (count == 0) {
				break;
			}
			if (count < 0) {
				if (count == NumericLimits<int64_t>::Minimum()) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
					                ERR_MSG("Avro file header has an invalid metadata count"));
				}
				count = -count;
				ReadHeaderLong(reader);
			}
			for (int64_t i = 0; i < count; i++) {
				AvroMetadataEntry entry;
				entry.key = ReadHeaderBytes(reader);
				entry.value = ReadHeaderBytes(reader);
				header.metadata.push_back(std::move(entry));
			}
		}
	} catch (const irs::SqlException &ex) {
		if (ex.Error().errcode == ERRCODE_BAD_COPY_FILE_FORMAT && reader.RanOut()) {
			return false;
		}
		throw;
	}
	if (reader.Remaining() < AVRO_SYNC_SIZE) {
		return false;
	}
	memcpy(header.sync, reader.Data() + reader.Position(), AVRO_SYNC_SIZE);
	header.size = AVRO_MAGIC_SIZE + reader.Position() + AVRO_SYNC_SIZE;
	bool has_schema = false;
	header.codec = std::nullopt;
	for (auto &entry : header.metadata) {
		if (entry.key == "avro.schema") {
			header.schema = entry.value;
			has_schema = true;
		} else if (entry.key == "avro.codec") {
			header.codec = AvroCodecFromName(entry.value);
		}
	}
	if (!has_schema) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT), ERR_MSG("Avro file header has no \"avro.schema\""));
	}
	return true;
}

void AvroWriteHeader(const std::vector<AvroMetadataEntry> &metadata, const char *sync, std::string &out) {
	out.append(AVRO_MAGIC, AVRO_MAGIC_SIZE);
	if (!metadata.empty()) {
		AppendLong(out, NumericCast<int64_t>(metadata.size()));
		for (auto &entry : metadata) {
			AppendBytes(out, entry.key);
			AppendBytes(out, entry.value);
		}
	}
	AppendLong(out, 0);
	out.append(sync, AVRO_SYNC_SIZE);
}

AvroDecompressor::AvroDecompressor(Allocator &allocator_p) : allocator(allocator_p) {
}

idx_t AvroDecompressor::Decompress(BlockCodec codec, const char *data, idx_t size, AllocatedData &out) {
	auto compressed = size;
	if (codec == BlockCodec::SNAPPY) {
		if (size < sizeof(uint32_t)) {
			ThrowCorrupt(codec, "the block is shorter than its checksum");
		}
		compressed -= sizeof(uint32_t);
	}
	idx_t length;
	std::string error;
	if (!decompressor.TryDecompress(codec, const_data_ptr_cast(data), compressed, allocator, AVRO_PADDING, out, length,
	                                error)) {
		ThrowCorrupt(codec, error);
	}
	if (codec == BlockCodec::SNAPPY && crc32_z(0, out.get(), length) != LoadBigEndian(data + compressed)) {
		ThrowCorrupt(codec, "CRC32 checksum mismatch");
	}
	return length;
}

AvroCompressor::AvroCompressor(std::optional<BlockCodec> codec_p, int level) : codec(codec_p) {
	if (codec) {
		compressor = std::make_unique<BlockCompressor>(*codec, level);
	}
}

idx_t AvroCompressor::MaxCompressedSize(idx_t size) {
	if (!compressor) {
		return size;
	}
	const idx_t checksum = codec == BlockCodec::SNAPPY ? sizeof(uint32_t) : 0;
	return compressor->MaxCompressedSize(size) + checksum;
}

idx_t AvroCompressor::Compress(const char *data, idx_t size, data_ptr_t out, idx_t capacity) {
	if (!compressor) {
		memcpy(out, data, size);
		return size;
	}
	const idx_t checksum = codec == BlockCodec::SNAPPY ? sizeof(uint32_t) : 0;
	auto length = compressor->Compress(const_data_ptr_cast(data), size, out, capacity - checksum);
	if (checksum) {
		StoreBigEndian(static_cast<uint32_t>(crc32_z(0, const_data_ptr_cast(data), size)), out + length);
		length += checksum;
	}
	return length;
}

} // namespace duckdb
