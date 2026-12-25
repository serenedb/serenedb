#pragma once

#include <cstdint>

namespace duckdb {

enum class JSONScanType : uint8_t {
	INVALID = 0,
	READ_JSON = 1,
	READ_JSON_OBJECTS = 2,
	SAMPLE = 3,
};

enum class JSONRecordType : uint8_t {
	AUTO_DETECT = 0,
	RECORDS = 1,
	VALUES = 2,
	FEATURES = 3,
};

enum class JSONFormat : uint8_t {
	AUTO_DETECT = 0,
	UNSTRUCTURED = 1,
	NEWLINE_DELIMITED = 2,
	ARRAY = 3,
};

} // namespace duckdb
