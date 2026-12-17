//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/text_form.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/typedefs.hpp"

#include <cstdint>

namespace duckdb {

struct TextForm {
	struct Postgres {};
	struct DuckDB {};
	struct DuckDBStrict {};
	struct Json {};
};

enum class TextFailure : uint8_t {
	NONE,
	SYNTAX,
	RANGE,
	MONTH,
	OFFSET,
	DISPLACEMENT,
	HEX_DIGIT,
	ODD_DIGITS,
	ESCAPE,
	UNTERMINATED,
	NON_ASCII
};

struct TextParsed {
	TextFailure failure;
	idx_t position;

	bool Ok() const {
		return failure == TextFailure::NONE;
	}
	bool OutOfRange() const {
		return failure == TextFailure::RANGE || failure == TextFailure::MONTH;
	}
};

} // namespace duckdb
