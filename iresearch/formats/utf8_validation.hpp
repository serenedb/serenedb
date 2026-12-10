//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/formats/utf8_validation.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/string.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/formats/byte_escaper.hpp"
#include "utf8proc_wrapper.hpp"

#include <string_view>
#include <utility>

namespace duckdb {

class Vector;

enum class Utf8Validation : uint8_t { STRICT_UTF8 = 1, REPLACE_UTF8 = 2, IGNORE_UTF8 = 3 };

Utf8Validation ParseUtf8Validation(const string &value);

bool Utf8TextValid(const char *data, idx_t size);

const ByteSet &NonAsciiBytes();

template <class VISIT>
void ForEachNonAscii(std::string_view data, VISIT &&visit) {
	ForEachSpecial(data, NonAsciiBytes(), std::forward<VISIT>(visit));
}

std::string_view Utf8Replacement(Utf8Validation mode);

void RepairUtf8(const char *data, idx_t size, std::string_view replacement, string &out);

string_t RepairUtf8(Utf8Validation mode, Vector &result, const char *data, idx_t size);

enum class Utf8Checked : uint8_t { VALID, REPAIRED, INVALID };

Utf8Checked RepairInvalidUtf8(Utf8Validation mode, Vector *result, const char *data, idx_t size, string_t &repaired);

inline Utf8Checked ValidateOrRepairUtf8(Utf8Validation mode, Vector *result, const char *data, idx_t size,
                                        string_t &repaired) {
	if (Utf8Proc::IsValid(data, size)) {
		return Utf8Checked::VALID;
	}
	return RepairInvalidUtf8(mode, result, data, size, repaired);
}

} // namespace duckdb
