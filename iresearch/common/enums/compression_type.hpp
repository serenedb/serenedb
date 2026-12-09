//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/enums/compression_type.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/storage/versions/storage_version.hpp"

namespace duckdb {

class StorageManager;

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
	COMPRESSION_SERENEDB_COUNT // This has to stay the last SereneDB entry!
};

inline bool IsSereneDBCompressionType(CompressionType type) {
	return type >= CompressionType::COMPRESSION_DICT_LZ4 && type < CompressionType::COMPRESSION_SERENEDB_COUNT;
}

struct CompressionAvailabilityResult {
private:
	enum class UnavailableReason : uint8_t {
		AVAILABLE,
		//! Introduced later, not available to this version
		NOT_AVAILABLE_YET,
		//! Used to be available, but isnt anymore
		DEPRECATED
	};

public:
	CompressionAvailabilityResult() = default;
	static CompressionAvailabilityResult Deprecated() {
		return CompressionAvailabilityResult(UnavailableReason::DEPRECATED);
	}
	static CompressionAvailabilityResult NotAvailableYet() {
		return CompressionAvailabilityResult(UnavailableReason::NOT_AVAILABLE_YET);
	}

public:
	bool IsAvailable() const {
		return reason == UnavailableReason::AVAILABLE;
	}
	bool IsDeprecated() {
		D_ASSERT(!IsAvailable());
		return reason == UnavailableReason::DEPRECATED;
	}
	bool IsNotAvailableYet() {
		D_ASSERT(!IsAvailable());
		return reason == UnavailableReason::NOT_AVAILABLE_YET;
	}

private:
	explicit CompressionAvailabilityResult(UnavailableReason reason) : reason(reason) {
	}

public:
	UnavailableReason reason = UnavailableReason::AVAILABLE;
};

CompressionAvailabilityResult CompressionTypeIsAvailable(CompressionType compression_type,
                                                         optional_ptr<StorageManager> storage_manager = nullptr);
CompressionAvailabilityResult CompressionTypeIsAvailable(CompressionType compression_type,
                                                         StorageVersion storage_version);
vector<string> ListCompressionTypes(void);
string CompressionTypeToString(CompressionType type);

} // namespace duckdb
