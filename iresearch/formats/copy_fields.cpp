#include "iresearch/formats/copy_fields.hpp"

#include "iresearch/common/likely.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/types/blob.hpp"
#include "iresearch/formats/byte_escaper.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <simdjson.h>

#include <bit>
#include <cstring>

namespace duckdb {

namespace {

struct CsvEscapedBlock {
	idx_t offset;
	idx_t available;
	CsvVector vector;
	uint64_t valid;
	uint64_t escapes;
	uint64_t escaped;
};

template <class VISIT>
void CsvScanEscapedBlocks(const char *data, idx_t size, char escape, uint64_t &escape_carry, VISIT &&visit) {
	simdjson::builtin::json_escape_scanner scanner {escape_carry};
	for (idx_t offset = 0; offset < size; offset += CSV_BLOCK_BYTES) {
		const idx_t available = size - offset < CSV_BLOCK_BYTES ? size - offset : CSV_BLOCK_BYTES;
		const uint64_t valid = BlockMask(available);
		const CsvVector vector = LoadBlock(data + offset, available);
		const uint64_t escapes = vector.Equal(escape) & valid;
		const uint64_t escaped = scanner.next(escapes).escaped;
		if (available < CSV_BLOCK_BYTES) {
			scanner.next_is_escaped = (escaped >> available) & 1;
		}
		escape_carry = scanner.next_is_escaped;
		if (!visit(CsvEscapedBlock {offset, available, vector, valid, escapes, escaped})) {
			return;
		}
	}
}


constexpr const char *SQLSTATE_BAD_COPY_FILE_FORMAT = "22P04";
constexpr idx_t PRINTOUT_BYTES = 100;

enum class Marker : uint8_t { END, DATA, MORE };

Marker AfterMarker(char line_break, bool crlf, const char *after, idx_t size) {
	if (size == 0) {
		return Marker::MORE;
	}
	const char next = after[0];
	if (line_break == '\0') {
		return next == '\n' || next == '\r' ? Marker::END : Marker::DATA;
	}
	if (!crlf) {
		return next == line_break ? Marker::END : Marker::DATA;
	}
	if (next != '\r') {
		return Marker::DATA;
	}
	if (size == 1) {
		return Marker::MORE;
	}
	return after[1] == '\n' ? Marker::END : Marker::DATA;
}

} // namespace

std::string_view UnescapePostgresText(std::string_view field, char *out, bool &escaped_high_or_nul) {
	escaped_high_or_nul = false;
	const char *end = RewriteSpecials(out, field, MatchAny('\\'), [&](char *&cursor, idx_t at) -> idx_t {
		idx_t i = at + 1;
		if (i == field.size()) {
			*cursor++ = '\\';
			return i;
		}
		const char e = field[i++];
		switch (e) {
		case 'b':
			*cursor++ = '\b';
			break;
		case 'f':
			*cursor++ = '\f';
			break;
		case 'n':
			*cursor++ = '\n';
			break;
		case 'r':
			*cursor++ = '\r';
			break;
		case 't':
			*cursor++ = '\t';
			break;
		case 'v':
			*cursor++ = '\v';
			break;
		case 'x': {
			int value = 0;
			idx_t digits = 0;
			for (; digits < 2 && i < field.size(); digits++, i++) {
				const int digit = Blob::HexValue(field[i]);
				if (digit < 0) {
					break;
				}
				value = value * 16 + digit;
			}
			escaped_high_or_nul |= digits > 0 && (value == 0 || value >= 0x80);
			*cursor++ = digits == 0 ? 'x' : static_cast<char>(value);
			break;
		}
		case '0':
		case '1':
		case '2':
		case '3':
		case '4':
		case '5':
		case '6':
		case '7': {
			int value = e - '0';
			for (idx_t digits = 1; digits < 3 && i < field.size() && Blob::OctalDigit(field[i]); digits++, i++) {
				value = value * 8 + (field[i] - '0');
			}
			value &= 0xFF;
			escaped_high_or_nul |= value == 0 || value >= 0x80;
			*cursor++ = static_cast<char>(value);
			break;
		}
		case '.':
			ThrowCopyError(SQLSTATE_BAD_COPY_FILE_FORMAT, "end-of-copy marker is not alone on its line");
		default:
			*cursor++ = e;
			break;
		}
		return i;
	});
	return {out, static_cast<size_t>(end - out)};
}

std::string_view UnquotePostgresCsv(std::string_view field, char quote, char escape, char *out) {
	bool quoted = false;
	const char *end = RewriteSpecials(out, field, MatchAny(quote, escape), [&](char *&cursor, idx_t at) -> idx_t {
		const char c = field[at];
		if (quoted && c == escape && at + 1 < field.size() && (field[at + 1] == escape || field[at + 1] == quote)) {
			*cursor++ = field[at + 1];
			return at + 2;
		}
		if (c == quote) {
			quoted = !quoted;
		} else {
			*cursor++ = c;
		}
		return at + 1;
	});
	return {out, static_cast<size_t>(end - out)};
}

void CopyEndMarkerScanner::LearnLineBreak(const char *data, idx_t at, idx_t size) {
	if (data[at] == '\n') {
		line_break = '\n';
	} else if (at + 1 < size) {
		crlf = data[at + 1] == '\n';
		line_break = crlf ? '\n' : '\r';
	} else {
		cr_pending = true;
	}
}

CopyEndScan CopyEndMarkerScanner::Scan(std::string_view chunk) {
	CopyEndScan result;
	if (ended) {
		return result;
	}
	if (cr_pending && !chunk.empty()) {
		cr_pending = false;
		crlf = chunk.front() == '\n';
		line_break = crlf ? '\n' : '\r';
		at_line_start = !crlf;
	}
	while (!pending.empty() && !chunk.empty()) {
		pending.push_back(chunk.front());
		const auto marker = pending.size() == 2 ? (pending[1] == '.' ? Marker::MORE : Marker::DATA)
		                                        : AfterMarker(line_break, crlf, pending.data() + 2, pending.size() - 2);
		if (marker == Marker::END) {
			ended = true;
			pending.clear();
			return result;
		}
		if (marker == Marker::MORE) {
			chunk.remove_prefix(1);
			continue;
		}
		pending.pop_back();
		escape_carry = pending == "\\" ? 1 : 0;
		at_line_start = false;
		carry = std::move(pending);
		pending.clear();
		result.carry = carry;
		break;
	}
	if (!pending.empty()) {
		return result;
	}
	result.data = ScanChunk(chunk);
	return result;
}

std::string_view CopyEndMarkerScanner::Finish() {
	if (ended) {
		pending.clear();
		return std::string_view();
	}
	carry = std::move(pending);
	pending.clear();
	return carry;
}

std::string_view CopyEndMarkerScanner::Hold(std::string_view chunk, idx_t at) {
	pending = chunk.substr(at);
	return chunk.substr(0, at);
}

DUCKDB_NOINLINE bool CopyEndMarkerScanner::StopsAtMarker(std::string_view chunk, idx_t offset, uint64_t candidates,
                                                         std::string_view &result) {
	const char *data = chunk.data();
	const idx_t size = chunk.size();
	for (; candidates; candidates &= candidates - 1) {
		const idx_t at = offset + NumericCast<idx_t>(std::countr_zero(candidates));
		if (at + 1 == size) {
			result = Hold(chunk, at);
			return true;
		}
		if (data[at + 1] != '.') {
			continue;
		}
		const auto marker = AfterMarker(line_break, crlf, data + at + 2, size - at - 2);
		if (marker == Marker::DATA) {
			continue;
		}
		if (marker == Marker::MORE) {
			result = Hold(chunk, at);
			return true;
		}
		ended = true;
		result = chunk.substr(0, at);
		return true;
	}
	return false;
}

template <char LINE_BREAK>
std::string_view CopyEndMarkerScanner::ScanBlocks(std::string_view chunk) {
	const char *data = chunk.data();
	const idx_t size = chunk.size();
	std::string_view result = chunk;
	bool line_start = at_line_start;
	uint64_t escape_state = escape_carry;
	CsvScanEscapedBlocks(
	    data, size, '\\', escape_state, [&](const CsvEscapedBlock &block) __attribute__((always_inline)) {
		    if constexpr (LINE_BREAK == '\0') {
			    if (line_break == '\0' && !cr_pending) {
				    const uint64_t breaks = block.vector.EqualAny('\n', '\r') & ~block.escaped & block.valid;
				    if (breaks) {
					    LearnLineBreak(data, block.offset + NumericCast<idx_t>(std::countr_zero(breaks)), size);
				    }
			    }
		    }
		    const char known_break = LINE_BREAK == '\0' ? line_break : LINE_BREAK;
		    const idx_t last = block.available - 1;
		    const bool block_line_start = line_start;
		    line_start =
		        known_break != '\0' && data[block.offset + last] == known_break && !((block.escaped >> last) & 1);
		    uint64_t candidates = block.escapes & ~block.escaped;
		    if (!candidates) {
			    return true;
		    }
		    const uint64_t starts = known_break == '\0' ? 0 : (block.vector.Equal(known_break) & ~block.escaped) << 1;
		    candidates &= starts | uint64_t(block_line_start);
		    return !candidates || !StopsAtMarker(chunk, block.offset, candidates, result);
	    });
	at_line_start = line_start;
	escape_carry = escape_state;
	return result;
}

std::string_view CopyEndMarkerScanner::ScanChunk(std::string_view chunk) {
	if (line_break == '\0') {
		return ScanBlocks<'\0'>(chunk);
	}
	return line_break == '\n' ? ScanBlocks<'\n'>(chunk) : ScanBlocks<'\r'>(chunk);
}

std::string CopyPrintout(std::string_view value) {
	if (value.size() <= PRINTOUT_BYTES) {
		return std::string(value);
	}
	idx_t size = PRINTOUT_BYTES;
	while (size != 0 && Utf8Proc::IsContinuation(static_cast<uint8_t>(value[size]))) {
		size--;
	}
	return absl::StrCat(value.substr(0, size), "...");
}

bool CopyValidText(std::string_view bytes) {
	return Utf8TextValid(bytes.data(), bytes.size());
}

std::string CopyInvalidUtf8(std::string_view bytes) {
	const idx_t valid = Utf8Proc::ValidPrefixLength(bytes.data(), bytes.size());
	idx_t offset = bytes.substr(0, valid).find('\0');
	idx_t length = 1;
	if (offset == std::string_view::npos) {
		D_ASSERT(valid < bytes.size());
		offset = valid;
		length = Utf8Proc::ClassifyLead(static_cast<uint8_t>(bytes[offset])).claimed;
	}
	const auto invalid = bytes.substr(offset, MinValue<idx_t>(offset + length, bytes.size()) - offset);
	return absl::StrCat("invalid byte sequence for encoding \"UTF8\":",
	                    absl::StrJoin(invalid, "", [](std::string *out, char byte) {
		                    absl::StrAppend(out, " 0x", absl::Hex(static_cast<uint8_t>(byte), absl::kZeroPad2));
	                    }));
}

std::string CopyContext(std::string_view source, idx_t line, std::string_view column, bool has_value,
                   std::string_view value) {
	return CopyContext(source, absl::StrCat("line ", line), column, has_value, value);
}

std::string CopyContext(std::string_view source, std::string_view position, std::string_view column, bool has_value,
                   std::string_view value) {
	const std::string_view column_prefix = column.empty() ? "" : ", column ";
	if (has_value) {
		return absl::StrCat(source, ", ", position, column_prefix, column, ": \"", value, "\"");
	}
	return absl::StrCat(source, ", ", position, column_prefix, column);
}

} // namespace duckdb
