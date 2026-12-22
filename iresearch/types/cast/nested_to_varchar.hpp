#pragma once

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"

namespace duckdb {

struct NestedChildText {
	idx_t (*length)(const string_t &string, bool &needs_quotes);
	idx_t (*write)(void *dest, const string_t &string, bool needs_quotes);
};

struct NestedToVarcharCast {
public:
	static const ByteSet QUOTE_BYTES;
	static const ByteSet OWN_TEXT_QUOTE_BYTES;
};

} // namespace duckdb
