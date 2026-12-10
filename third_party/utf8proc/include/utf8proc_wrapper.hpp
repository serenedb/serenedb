//===----------------------------------------------------------------------===//
//                         DuckDB
//
// utf8proc_wrapper.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <bit>
#include <string>
#include <string_view>
#include <cassert>
#include <cstring>
#include <cstdint>

#include "simdutf.h"

namespace duckdb {
class GraphemeIterator;

enum class UnicodeType { INVALID, ASCII, UTF8 };
enum class UnicodeInvalidReason { BYTE_MISMATCH, INVALID_UNICODE };

class Utf8Proc {
public:
	static constexpr size_t SHORT_ASCII_BYTES = 64;

	//! Distinguishes ASCII, Valid UTF8 and Invalid UTF8 strings
	static UnicodeType Analyze(const char *s, size_t len, UnicodeInvalidReason *invalid_reason = nullptr,
	                           size_t *invalid_pos = nullptr);
	//! Performs UTF NFC normalization of string, return value needs to be free'd
	static char *Normalize(const char *s, size_t len);
	static constexpr size_t SIMD_ASCII_BYTES = 256;
	static size_t AsciiPrefix(const char *s, size_t len) {
		if (len >= SIMD_ASCII_BYTES) {
			const auto ascii = simdutf::validate_ascii_with_errors(s, len);
			return ascii.error == simdutf::error_code::SUCCESS ? len : ascii.count;
		}
		static constexpr uint64_t MASK = 0x8080808080808080ULL;
		const auto word = [s](size_t at) {
			uint64_t value;
			memcpy(&value, s + at, sizeof(value));
			return value;
		};
		const auto first = [](uint64_t high) {
			if constexpr (std::endian::native == std::endian::big) {
				return static_cast<size_t>(std::countl_zero(high)) / 8;
			}
			return static_cast<size_t>(std::countr_zero(high)) / 8;
		};
		size_t i = 0;
		for (; i + 4 * sizeof(uint64_t) <= len; i += 4 * sizeof(uint64_t)) {
			if ((word(i) | word(i + 8) | word(i + 16) | word(i + 24)) & MASK) {
				break;
			}
		}
		for (; i + sizeof(uint64_t) <= len; i += sizeof(uint64_t)) {
			if (const auto high = word(i) & MASK) {
				return i + first(high);
			}
		}
		if (i == len) {
			return len;
		}
		if (len >= sizeof(uint64_t)) {
			const auto high = word(len - sizeof(uint64_t)) & MASK;
			return high ? len - sizeof(uint64_t) + first(high) : len;
		}
		while (i < len && !(static_cast<uint8_t>(s[i]) & 0x80)) {
			i++;
		}
		return i;
	}
	static bool IsAscii(const char *s, size_t len) {
		return AsciiPrefix(s, len) == len;
	}
	//! Returns whether or not the UTF8 string is valid
	static bool IsValid(const char *s, size_t len) {
		if (len <= SHORT_ASCII_BYTES && IsAscii(s, len)) {
			return true;
		}
		return simdutf::validate_utf8(s, len);
	}
	static size_t ValidPrefixLength(const char *s, size_t len) {
		const auto result = simdutf::validate_utf8_with_errors(s, len);
		return result.error == simdutf::error_code::SUCCESS ? len : result.count;
	}
	struct Lead {
		uint8_t claimed;
		uint8_t low;
		uint8_t high;
	};
	static constexpr Lead ClassifyLead(uint8_t lead) {
		if (lead < 0xC0) {
			return {1, 0xFF, 0x00};
		}
		if (lead < 0xE0) {
			return lead < 0xC2 ? Lead {2, 0xFF, 0x00} : Lead {2, 0x80, 0xBF};
		}
		if (lead < 0xF0) {
			return {3, static_cast<uint8_t>(lead == 0xE0 ? 0xA0 : 0x80),
			        static_cast<uint8_t>(lead == 0xED ? 0x9F : 0xBF)};
		}
		if (lead < 0xF8) {
			return lead > 0xF4 ? Lead {4, 0xFF, 0x00}
			                   : Lead {4, static_cast<uint8_t>(lead == 0xF0 ? 0x90 : 0x80),
			                           static_cast<uint8_t>(lead == 0xF4 ? 0x8F : 0xBF)};
		}
		return {1, 0xFF, 0x00};
	}
	static constexpr bool IsContinuation(uint8_t byte) {
		return (byte & 0xC0) == 0x80;
	}
	static constexpr bool IsContinuation(char byte) {
		return IsContinuation(static_cast<uint8_t>(byte));
	}
	static constexpr bool IsLead(uint8_t byte) {
		return !IsContinuation(byte) && byte < 0xF8;
	}
	//! The length of the maximal subpart at the start of [s], which is not valid UTF-8: the longest prefix of a
	//! well-formed sequence, or one byte
	static size_t InvalidSequenceLength(const char *s, size_t len) {
		const auto lead = ClassifyLead(static_cast<uint8_t>(s[0]));
		if (lead.low > lead.high) {
			return 1;
		}
		const size_t needed = lead.claimed - 1;
		uint8_t low = lead.low;
		uint8_t high = lead.high;
		size_t length = 1;
		while (length <= needed && length < len) {
			const auto byte = static_cast<uint8_t>(s[length]);
			if (byte < low || byte > high) {
				break;
			}
			length++;
			low = 0x80;
			high = 0xBF;
		}
		return length;
	}
	//! Calls valid(run, length) for every valid run of [s] and invalid() for every maximal subpart between them
	template <class VALID, class INVALID>
	static void ForEachValidRun(const char *s, size_t len, VALID &&valid, INVALID &&invalid) {
		size_t i = 0;
		while (i < len) {
			const size_t run = ValidPrefixLength(s + i, len - i);
			valid(s + i, run);
			if (run == len - i) {
				return;
			}
			invalid();
			i += run;
			i += InvalidSequenceLength(s + i, len - i);
		}
	}
	//! Replaces every invalid sequence of [s] with [special_flag] in place and returns the new length
	static size_t MakeValid(char *s, size_t len, char special_flag = '?');
	//! Creates a new string with invalid UTF-8 characters removed
	static std::string RemoveInvalid(const char *s, size_t len);
	//! Returns the position (in bytes) of the next grapheme cluster
	static size_t NextGraphemeCluster(const char *s, size_t len, size_t pos);
	//! Returns the position (in bytes) of the previous grapheme cluster
	static size_t PreviousGraphemeCluster(const char *s, size_t len, size_t pos);

	//! Find the next legal-UTF8 string
	static bool FindNextLegalUTF8(std::string &str);

	//! Given a string that may end with a truncated (incomplete) UTF-8 sequence,
	//! compute the smallest valid UTF-8 string that is strictly greater than every
	//! string that shares the same byte prefix.  Returns false when no finite upper
	//! bound exists (e.g. the string is empty or consists entirely of U+10FFFF).
	static bool ValidUpperBound(std::string_view str, std::string &result);

	//! Given a string that may contain an invalid or truncated UTF-8 sequence,
	//! compute a valid UTF-8 lower bound by replacing the first invalid byte (and
	//! everything after it) with a NUL byte.
	static bool ValidLowerBound(std::string_view str, std::string &result);

	//! Transform a codepoint to utf8 and writes it to "c", sets "sz" to the size of the codepoint
	static bool CodepointToUtf8(int cp, int &sz, char *c);
	//! Returns the codepoint length in bytes when encoded in UTF8
	static int CodepointLength(int cp);
	//! Transform a UTF8 string to a codepoint; returns the codepoint and writes the length of the codepoint (in UTF8)
	//! to sz length is the number of bytes available at c, used to reject truncated multi-byte sequences
	static int32_t UTF8ToCodepoint(const char *c, int &sz, size_t length);
	//! Returns the render width of a single character in a string
	static size_t RenderWidth(const char *s, size_t len, size_t pos);
	static size_t RenderWidth(std::string_view str);

	static int32_t CodepointToUpper(int32_t codepoint);
	static int32_t CodepointToLower(int32_t codepoint);

	//! Constructs a class that can be iterated over to fetch grapheme clusters in a string
	static GraphemeIterator GraphemeClusters(const char *s, size_t len);

	//! Returns the number of grapheme clusters in a string
	static size_t GraphemeCount(const char *s, size_t len);
};

struct GraphemeCluster {
	size_t start;
	size_t end;
};

class GraphemeIterator {
public:
	GraphemeIterator(const char *s, size_t len);

private:
	const char *s;
	size_t len;

private:
	class GraphemeClusterIterator {
	public:
		GraphemeClusterIterator(const char *s, size_t len);

		const char *s;
		size_t len;
		GraphemeCluster cluster;

	public:
		void Next();
		void SetInvalid();
		bool IsInvalid() const;

		GraphemeClusterIterator &operator++();
		bool operator!=(const GraphemeClusterIterator &other) const;
		GraphemeCluster operator*() const;
	};

public:
	GraphemeClusterIterator begin() { // NOLINT: match stl API
		return GraphemeClusterIterator(s, len);
	}
	GraphemeClusterIterator end() { // NOLINT: match stl API
		return GraphemeClusterIterator(nullptr, 0);
	}
};

} // namespace duckdb
