#include "iresearch/common/enums/compression_type.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/string_util.hpp"

namespace duckdb {

// LCOV_EXCL_START

vector<string> ListCompressionTypes(void) {
	vector<string> compression_types;
	uint8_t amount_of_compression_options = (uint8_t)CompressionType::ENUM_SIZE;
	compression_types.reserve(amount_of_compression_options);
	for (uint8_t i = 0; i < amount_of_compression_options; i++) {
		compression_types.push_back(CompressionTypeToString((CompressionType)i));
	}
	return compression_types;
}

string CompressionTypeToString(CompressionType type) {
	switch (type) {
	case CompressionType::COMPRESSION_AUTO:
		return "Auto";
	case CompressionType::COMPRESSION_UNCOMPRESSED:
		return "Uncompressed";
	case CompressionType::COMPRESSION_CONSTANT:
		return "Constant";
	case CompressionType::COMPRESSION_RLE:
		return "RLE";
	case CompressionType::COMPRESSION_DICTIONARY:
		return "Dictionary";
	case CompressionType::COMPRESSION_PFOR_DELTA:
		return "PFOR";
	case CompressionType::COMPRESSION_BITPACKING:
		return "BitPacking";
	case CompressionType::COMPRESSION_FSST:
		return "FSST";
	case CompressionType::COMPRESSION_CHIMP:
		return "Chimp";
	case CompressionType::COMPRESSION_PATAS:
		return "Patas";
	case CompressionType::COMPRESSION_ZSTD:
		return "ZSTD";
	case CompressionType::COMPRESSION_ALP:
		return "ALP";
	case CompressionType::COMPRESSION_ALPRD:
		return "ALPRD";
	case CompressionType::COMPRESSION_ROARING:
		return "Roaring";
	case CompressionType::COMPRESSION_DICT_FSST:
		return "DICT_FSST";
	case CompressionType::COMPRESSION_EMPTY:
		return "Empty Validity";
	case CompressionType::COMPRESSION_DICT_LZ4:
		return "DICT_LZ4";
	case CompressionType::COMPRESSION_DICT_ZSTD:
		return "DICT_ZSTD";
	case CompressionType::COMPRESSION_LZ4:
		return "LZ4";
	case CompressionType::COMPRESSION_COL_DICT_FSST_PLUS:
		return "DICT_FSST_PLUS";
	case CompressionType::COMPRESSION_COL_FSST_PLUS:
		return "FSST_PLUS";
	case CompressionType::COMPRESSION_COL_DICT_ONPAIR:
		return "DICT_ONPAIR";
	case CompressionType::COMPRESSION_COL_ONPAIR:
		return "ONPAIR";
	case CompressionType::COMPRESSION_COL_DICT_FSST12:
		return "DICT_FSST12";
	case CompressionType::COMPRESSION_COL_FSST12:
		return "FSST12";
	case CompressionType::COMPRESSION_COL_DELTA:
		return "DELTA";
	case CompressionType::COMPRESSION_COL_DICT:
		return "DICT";
	case CompressionType::COMPRESSION_COL_DELTA_LZ4:
		return "DELTA_LZ4";
	case CompressionType::COMPRESSION_COL_RLE_LZ4:
		return "RLE_LZ4";
	case CompressionType::COMPRESSION_COL_DELTA_ZSTD:
		return "DELTA_ZSTD";
	case CompressionType::COMPRESSION_COL_RLE_ZSTD:
		return "RLE_ZSTD";
	default:
		throw InternalException("Unrecognized compression type!");
	}
}
// LCOV_EXCL_STOP

} // namespace duckdb
