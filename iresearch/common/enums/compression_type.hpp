//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/enums/compression_type.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"
#include <vector>
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/storage/versions/storage_version.hpp"

#include <magic_enum/magic_enum.hpp>

namespace duckdb {

enum class CompressionType : uint8_t {
	COMPRESSION_AUTO = 0,
	COMPRESSION_UNCOMPRESSED = 1,
	COMPRESSION_CONSTANT = 2, // internal only
	COMPRESSION_RLE = 3,
	COMPRESSION_DICTIONARY = 4,
	COMPRESSION_PFOR_DELTA = 5,
	COMPRESSION_BITPACKING = 6,
	COMPRESSION_FSST = 7,
	COMPRESSION_CHIMP = 8,
	COMPRESSION_PATAS = 9,
	COMPRESSION_ALP = 10,
	COMPRESSION_ALPRD = 11,
	COMPRESSION_ZSTD = 12,
	COMPRESSION_ROARING = 13,
	COMPRESSION_EMPTY = 14, // internal only
	COMPRESSION_DICT_FSST = 15,
	ENUM_SIZE, // This has to stay the last entry of the type!
	COMPRESSION_DICT_LZ4 = 100,
	COMPRESSION_DICT_ZSTD,
	COMPRESSION_LZ4,
	COMPRESSION_COL_DICT_FSST_PLUS,
	COMPRESSION_COL_FSST_PLUS,
	COMPRESSION_COL_DICT_ONPAIR,
	COMPRESSION_COL_ONPAIR,
	COMPRESSION_COL_DICT_FSST12,
	COMPRESSION_COL_FSST12,
	COMPRESSION_COL_DELTA,
	COMPRESSION_COL_DICT,
	COMPRESSION_COL_DELTA_LZ4,
	COMPRESSION_COL_RLE_LZ4,
	COMPRESSION_COL_DELTA_ZSTD,
	COMPRESSION_COL_RLE_ZSTD,
	COMPRESSION_BEST_SPEED,
	COMPRESSION_BEST_SIZE,
	COMPRESSION_SERENEDB_COUNT // This has to stay the last SereneDB entry!
};

inline bool IsSereneDBCompressionType(CompressionType type) {
	return type >= CompressionType::COMPRESSION_DICT_LZ4 && type < CompressionType::COMPRESSION_SERENEDB_COUNT;
}

inline bool CompressionTypeIsDeprecated(CompressionType type) {
	return type == CompressionType::COMPRESSION_PATAS || type == CompressionType::COMPRESSION_CHIMP;
}

std::string_view CompressionTypeToString(CompressionType type);

} // namespace duckdb

namespace magic_enum {

template <>
constexpr customize::customize_t
customize::enum_name<duckdb::CompressionType>(duckdb::CompressionType value) noexcept {
	switch (value) {
	case duckdb::CompressionType::COMPRESSION_AUTO:
		return "AUTO";
	case duckdb::CompressionType::COMPRESSION_UNCOMPRESSED:
		return "UNCOMPRESSED";
	case duckdb::CompressionType::COMPRESSION_CONSTANT:
		return "CONSTANT";
	case duckdb::CompressionType::COMPRESSION_RLE:
		return "RLE";
	case duckdb::CompressionType::COMPRESSION_DICTIONARY:
		return "DICTIONARY";
	case duckdb::CompressionType::COMPRESSION_PFOR_DELTA:
		return "PFOR";
	case duckdb::CompressionType::COMPRESSION_BITPACKING:
		return "BITPACKING";
	case duckdb::CompressionType::COMPRESSION_FSST:
		return "FSST";
	case duckdb::CompressionType::COMPRESSION_CHIMP:
		return "CHIMP";
	case duckdb::CompressionType::COMPRESSION_PATAS:
		return "PATAS";
	case duckdb::CompressionType::COMPRESSION_ALP:
		return "ALP";
	case duckdb::CompressionType::COMPRESSION_ALPRD:
		return "ALPRD";
	case duckdb::CompressionType::COMPRESSION_ZSTD:
		return "ZSTD";
	case duckdb::CompressionType::COMPRESSION_ROARING:
		return "ROARING";
	case duckdb::CompressionType::COMPRESSION_EMPTY:
		return "EMPTY";
	case duckdb::CompressionType::COMPRESSION_DICT_FSST:
		return "DICT_FSST";
	case duckdb::CompressionType::COMPRESSION_DICT_LZ4:
		return "DICT_LZ4";
	case duckdb::CompressionType::COMPRESSION_DICT_ZSTD:
		return "DICT_ZSTD";
	case duckdb::CompressionType::COMPRESSION_LZ4:
		return "LZ4";
	case duckdb::CompressionType::COMPRESSION_COL_DICT_FSST_PLUS:
		return "DICT_FSST_PLUS";
	case duckdb::CompressionType::COMPRESSION_COL_FSST_PLUS:
		return "FSST_PLUS";
	case duckdb::CompressionType::COMPRESSION_COL_DICT_ONPAIR:
		return "DICT_ONPAIR";
	case duckdb::CompressionType::COMPRESSION_COL_ONPAIR:
		return "ONPAIR";
	case duckdb::CompressionType::COMPRESSION_COL_DICT_FSST12:
		return "DICT_FSST12";
	case duckdb::CompressionType::COMPRESSION_COL_FSST12:
		return "FSST12";
	case duckdb::CompressionType::COMPRESSION_COL_DELTA:
		return "DELTA";
	case duckdb::CompressionType::COMPRESSION_COL_DICT:
		return "DICT";
	case duckdb::CompressionType::COMPRESSION_COL_DELTA_LZ4:
		return "DELTA_LZ4";
	case duckdb::CompressionType::COMPRESSION_COL_RLE_LZ4:
		return "RLE_LZ4";
	case duckdb::CompressionType::COMPRESSION_COL_DELTA_ZSTD:
		return "DELTA_ZSTD";
	case duckdb::CompressionType::COMPRESSION_COL_RLE_ZSTD:
		return "RLE_ZSTD";
	case duckdb::CompressionType::COMPRESSION_BEST_SPEED:
		return "BEST_SPEED";
	case duckdb::CompressionType::COMPRESSION_BEST_SIZE:
		return "BEST_SIZE";
	case duckdb::CompressionType::ENUM_SIZE:
	case duckdb::CompressionType::COMPRESSION_SERENEDB_COUNT:
		return invalid_tag;
	}
	return default_tag;
}

} // namespace magic_enum
