//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/formats/json_ranges.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/formats/byte_escaper.hpp"

#include <simdjson.h>

#include <bit>
#include <cstring>

namespace duckdb {

extern const ByteSet JSON_QUOTED_BYTES;
extern const ByteSet JSON_ESCAPED_BYTES;
extern const ByteSet JSON_WRITTEN_BYTES;

inline idx_t JsonEscapeExtra(char byte) {
	switch (byte) {
	case '"':
	case '\\':
	case '\b':
	case '\f':
	case '\n':
	case '\r':
	case '\t':
		return 1;
	default:
		return 5;
	}
}

struct JsonBlock {
	idx_t offset;
	CsvVector vector;
	uint64_t valid;
	uint64_t quotes;
	uint64_t strings;

	template <class... BYTES>
	uint64_t Marks(BYTES... bytes) const {
		return vector.EqualAny(bytes...) & valid;
	}
	uint64_t Opens() const {
		return Marks('{', '[') & ~strings;
	}
	uint64_t Closes() const {
		return Marks('}', ']') & ~strings;
	}
};

template <class VISIT>
void ScanJsonBlocks(const char *data, idx_t size, uint64_t &escape_carry, uint64_t &in_string, VISIT &&visit) {
	simdjson::builtin::json_string_scanner scanner {{escape_carry}, in_string};
	for (idx_t offset = 0; offset < size; offset += CSV_BLOCK_BYTES) {
		const idx_t available = MinValue<idx_t>(size - offset, CSV_BLOCK_BYTES);
		const uint64_t valid = BlockMask(available);
		const CsvVector vector = LoadBlock(data + offset, available);
		const auto strings = scanner.next(vector.Equal('\\') & valid, vector.Equal('"') & valid);
		if (available < CSV_BLOCK_BYTES) {
			scanner.escape_scanner.next_is_escaped = (strings.escaped() >> available) & 1;
		}
		escape_carry = scanner.escape_scanner.next_is_escaped;
		in_string = scanner.prev_in_string;
		if (!visit(JsonBlock {offset, vector, valid, strings.quote(), strings.in_string()})) {
			return;
		}
	}
}

inline idx_t JsonContainerEnd(const char *data, idx_t size) {
	uint64_t escape_carry = 0;
	uint64_t in_string = 0;
	int64_t depth = 0;
	idx_t found = DConstants::INVALID_INDEX;
	ScanJsonBlocks(data, size, escape_carry, in_string, [&](const JsonBlock &block) {
		const uint64_t opens = block.Opens();
		for (uint64_t marks = opens | block.Closes(); marks; marks &= marks - 1) {
			const auto bit = std::countr_zero(marks);
			depth += (opens >> bit) & 1 ? 1 : -1;
			if (depth == 0) {
				found = block.offset + static_cast<idx_t>(bit) + 1;
				return false;
			}
		}
		return true;
	});
	return found;
}

inline idx_t JsonStringEnd(const char *data, idx_t size) {
	uint64_t escape_carry = 0;
	uint64_t in_string = 0;
	idx_t found = DConstants::INVALID_INDEX;
	ScanJsonBlocks(data, size, escape_carry, in_string, [&](const JsonBlock &block) {
		if (const uint64_t closing = block.quotes & ~block.strings) {
			found = block.offset + static_cast<idx_t>(std::countr_zero(closing)) + 1;
			return false;
		}
		return true;
	});
	return found;
}

inline bool IsJsonSpace(char c) {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r';
}

inline idx_t JsonSkipSpace(const char *data, idx_t size, idx_t position) {
	while (position < size && IsJsonSpace(data[position])) {
		position++;
	}
	return position;
}

inline idx_t JsonContainerStart(const char *data, idx_t size) {
	const idx_t start = JsonSkipSpace(data, size, 0);
	return start < size && (data[start] == '{' || data[start] == '[') ? start : size;
}

inline idx_t JsonArrayLength(const char *data, idx_t size) {
	const idx_t first = JsonSkipSpace(data, size, 1);
	if (first < size && data[first] == ']') {
		return 0;
	}
	uint64_t escape_carry = 0;
	uint64_t in_string = 0;
	int64_t depth = 0;
	idx_t commas = 0;
	ScanJsonBlocks(data, size, escape_carry, in_string, [&](const JsonBlock &block) {
		const uint64_t opens = block.Opens();
		const uint64_t closes = block.Closes();
		const uint64_t separators = block.Marks(',') & ~block.strings;
		for (uint64_t marks = opens | closes | separators; marks; marks &= marks - 1) {
			const uint64_t mark = marks & (~marks + 1);
			if (opens & mark) {
				depth++;
			} else if (closes & mark) {
				if (--depth == 0) {
					return false;
				}
			} else if (depth == 1) {
				commas++;
			}
		}
		return true;
	});
	return commas + 1;
}

enum class JsonRangeOrigin : uint8_t { BEFORE_ARRAY, OUTSIDE, STRING, ESCAPED };

constexpr idx_t JSON_RANGE_ORIGINS = 4;

struct JsonRangeEntry;

struct JsonRangeStart {
	JsonRangeOrigin origin = JsonRangeOrigin::BEFORE_ARRAY;
	int64_t depth = 0;

	uint8_t Origin() const {
		return static_cast<uint8_t>(origin);
	}
	bool Accepts(const JsonRangeEntry &) const {
		return true;
	}
	JsonRangeStart Next(const JsonRangeEntry &entry) const;
};

struct JsonRangeEntry {
	JsonRangeStart end;
	bool computed = false;
};

inline JsonRangeStart JsonRangeStart::Next(const JsonRangeEntry &entry) const {
	return JsonRangeStart {entry.end.origin, depth + entry.end.depth};
}

JsonRangeEntry JsonRangeTransfer(const char *data, idx_t size, JsonRangeOrigin origin, bool file_start);
void JsonRangeTransfers(const char *data, idx_t size, JsonRangeEntry &outside, JsonRangeEntry &string);
idx_t JsonArraySeparator(const char *data, idx_t size, const JsonRangeStart &start);
idx_t JsonValueStart(const char *data, idx_t size, const JsonRangeStart &start);

} // namespace duckdb
