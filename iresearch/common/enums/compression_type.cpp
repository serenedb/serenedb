#include "iresearch/common/enums/compression_type.hpp"
#include "iresearch/common/exception.hpp"

namespace duckdb {

// LCOV_EXCL_START

std::string_view CompressionTypeToString(CompressionType type) {
	switch (type) {
	case CompressionType::COMPRESSION_AUTO:
		return "Auto";
	case CompressionType::COMPRESSION_UNCOMPRESSED:
		return "Uncompressed";
	case CompressionType::COMPRESSION_CONSTANT:
		return "Constant";
	case CompressionType::COMPRESSION_DICTIONARY:
		return "Dictionary";
	case CompressionType::COMPRESSION_PFOR_DELTA:
		return "PFOR";
	case CompressionType::COMPRESSION_BITPACKING:
		return "BitPacking";
	case CompressionType::COMPRESSION_CHIMP:
		return "Chimp";
	case CompressionType::COMPRESSION_PATAS:
		return "Patas";
	case CompressionType::COMPRESSION_ROARING:
		return "Roaring";
	case CompressionType::COMPRESSION_EMPTY:
		return "Empty Validity";
	default: {
		const auto name = magic_enum::enum_name(type);
		if (name.empty()) {
			throw InternalException("Unrecognized compression type!");
		}
		return name;
	}
	}
}
// LCOV_EXCL_STOP

} // namespace duckdb
