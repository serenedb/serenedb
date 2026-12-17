//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/string_util.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/optional_idx.hpp"
#include <utility>
#include <set>
#include <vector>
#include "iresearch/utils/containers/node_hash_map.hpp"

#include <absl/base/attributes.h>
#include <absl/hash/internal/hash.h>
#include <cstring>

namespace duckdb {

class Identifier;
struct string_t;

#ifndef DUCKDB_QUOTE_DEFINE
// Preprocessor trick to allow text to be converted to C-string / string
// Expected use is:
//	#ifdef SOME_DEFINE
//	string str = DUCKDB_QUOTE_DEFINE(SOME_DEFINE)
//	...do something with str
//	#endif SOME_DEFINE
#define DUCKDB_QUOTE_DEFINE_IMPL(x) #x
#define DUCKDB_QUOTE_DEFINE(x)      DUCKDB_QUOTE_DEFINE_IMPL(x)
#endif

/**
 * String Utility Functions
 * Note that these are not the most efficient implementations (i.e., they copy
 * memory) and therefore they should only be used for debug messages and other
 * such things.
 */
class StringUtil {
public:
	static uint8_t GetHexValue(char c);

	static uint8_t GetBinaryValue(char c) {
		if (c >= '0' && c <= '1') {
			return UnsafeNumericCast<uint8_t>(c - '0');
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
		                ERR_MSG("Invalid input for binary digit: ", std::string_view(&c, 1)));
	}

	static bool CharacterIsNewline(char c) {
		return c == '\n' || c == '\r';
	}
	static bool CharacterIsOperator(char c) {
		if (c == '_') {
			return false;
		}
		if (c >= '!' && c <= '/') {
			return true;
		}
		if (c >= ':' && c <= '@') {
			return true;
		}
		if (c >= '[' && c <= '`') {
			return true;
		}
		if (c >= '{' && c <= '~') {
			return true;
		}
		return false;
	}

	//! Replaces a prefix with its exclusive upper bound in byte order
	DUCKDB_API static bool FindNextPrefix(std::string &prefix);

	//! Repeat a string multiple times
	DUCKDB_API static std::string Repeat(std::string_view str, const idx_t n);

	//! Split the input string based on newline char
	DUCKDB_API static std::vector<std::string> Split(std::string_view str, char delimiter);

	//! Split the input string, ignore delimiters within parentheses. Note: leading/trailing spaces are NOT stripped
	DUCKDB_API static std::vector<std::string> SplitWithParentheses(std::string_view str, char delimiter = ',',
	                                                      char par_open = '(', char par_close = ')');

	//! Read one quoted token with doubled-quote escaping. On failure, leave pos and result unchanged.
	DUCKDB_API static bool TryParseQuotedString(std::string_view str, idx_t &pos, std::string &result, char quote = '"');

	//! Encode special URL characters in a string
	DUCKDB_API static std::string URLEncode(std::string_view str, bool encode_slash = true);
	DUCKDB_API static idx_t URLEncodeSize(const char *input, idx_t input_size, bool encode_slash = true);
	DUCKDB_API static void URLEncodeBuffer(const char *input, idx_t input_size, char *output, bool encode_slash = true);
	//! Decode URL escape sequences (e.g. %20) in a string
	DUCKDB_API static std::string URLDecode(std::string_view str, bool plus_to_space = false);
	DUCKDB_API static idx_t URLDecodeSize(const char *input, idx_t input_size, bool plus_to_space = false);
	DUCKDB_API static void URLDecodeBuffer(const char *input, idx_t input_size, char *output,
	                                       bool plus_to_space = false);

	//! BOM skipping (https://en.wikipedia.org/wiki/Byte_order_mark)
	DUCKDB_API static void SkipBOM(const char *buffer_ptr, const idx_t &buffer_size, idx_t &buffer_pos);
	static bool StartsWithBOM(std::string_view text) {
		return text.starts_with("\xEF\xBB\xBF");
	}

	DUCKDB_API static idx_t ToUnsigned(std::string_view str);
	DUCKDB_API static int64_t ToSigned(std::string_view str);

	//! Return a string that formats the give number of bytes
	DUCKDB_API static std::string BytesToHumanReadableString(idx_t bytes, idx_t multiplier = 1024);
	DUCKDB_API static std::string FormatTiming(double seconds);
	//! Remove the redundant outer pair of parentheses wrapping an expression, e.g. "(a >= 1)" -> "a >= 1".
	DUCKDB_API static std::string StripOuterParens(std::string text);

	DUCKDB_API static std::string TryParseFormattedBytes(const std::string &arg, idx_t &result);

	DUCKDB_API static idx_t ParseFormattedBytes(const std::string &arg);

	//! Convert a string to Title Case
	DUCKDB_API static std::string Title(std::string_view str);

	DUCKDB_API static bool IsLower(std::string_view str);
	DUCKDB_API static bool IsUpper(std::string_view str);

	//! Case insensitive hash
	static uint64_t CIHash(std::string_view str) {
		return StringUtil::CIHash(str.data(), str.size());
	}
	static uint64_t CIHash(const char *str, idx_t size) {
		return absl::hash_internal::CaseInsensitiveHash64(str, size);
	}

	//! Case insensitive compare
	DUCKDB_API static bool CILessThan(std::string_view l1, std::string_view l2);

	DUCKDB_API static idx_t CIFind(const std::vector<Identifier> &vec, const Identifier &str);

	//! Format a string using printf semantics
	template <typename... ARGS>
	static std::string Format(std::string_view fmt_str, const ARGS &...params) {
		return Exception::ConstructMessage(fmt_str, params...);
	}

	//! Split the input string into a vector of strings based on the split string
	DUCKDB_API static std::vector<std::string> Split(std::string_view input, std::string_view split);

	//! Remove the all chars from chars_to_trim char in the right end of the string
	DUCKDB_API static void RTrim(std::string &str, std::string_view chars_to_trim);

	//! Get the levenshtein distance from two strings
	//! The not_equal_penalty is the penalty given when two characters in a string are not equal
	//! The regular levenshtein distance has a not equal penalty of 1, which means changing a character is as expensive
	//! as adding or removing one For similarity searches we often want to give extra weight to changing a character For
	//! example: with an equal penalty of 1, "pg_am" is closer to "depdelay" than "depdelay_minutes"
	//! with an equal penalty of 3, "depdelay_minutes" is closer to "depdelay" than to "pg_am"
	DUCKDB_API static idx_t LevenshteinDistance(std::string_view s1, std::string_view s2, idx_t not_equal_penalty = 1);

	//! Returns the similarity score between two strings (edit distance metric - lower is more similar)
	DUCKDB_API static idx_t SimilarityScore(std::string_view s1, std::string_view s2);
	//! Returns a normalized similarity rating between 0.0 - 1.0 (higher is more similar)
	DUCKDB_API static double SimilarityRating(std::string_view s1, std::string_view s2);
	//! Get the top-n strings (sorted by the given score distance) from a set of scores.
	//! The scores should be normalized between 0.0 and 1.0, where 1.0 is the highest score
	//! At least one entry is returned (if there is one).
	//! Strings are only returned if they have a score higher than the threshold.
	DUCKDB_API static std::vector<std::string> TopNStrings(std::vector<std::pair<std::string, double>> scores, idx_t n = 5,
	                                             double threshold = 0.5);
	//! DEPRECATED: old TopNStrings method that uses the levenshtein distance metric instead of the normalized 0.0 - 1.0
	//! rating
	DUCKDB_API static std::vector<std::string> TopNStrings(const std::vector<std::pair<std::string, idx_t>> &scores, idx_t n = 5,
	                                             idx_t threshold = 5);
	//! Computes the levenshtein distance of each string in strings, and compares it to target, then returns TopNStrings
	//! with the given params.
	DUCKDB_API static std::vector<std::string> TopNLevenshtein(const std::vector<std::string> &strings, std::string_view target,
	                                                 idx_t n = 5, idx_t threshold = 5);
	//! Computes the jaro winkler distance of each string in strings, and compares it to target, then returns
	//! TopNStrings with the given params.
	DUCKDB_API static std::vector<std::string> TopNJaroWinkler(const std::vector<std::string> &strings, std::string_view target,
	                                                 idx_t n = 5, double threshold = 0.5);
	DUCKDB_API static std::vector<std::string> TopNJaroWinkler(const std::vector<std::string> &strings, const Identifier &target,
	                                                 idx_t n = 5, double threshold = 0.5);
	DUCKDB_API static std::string CandidatesMessage(const std::vector<std::string> &candidates,
	                                           std::string_view candidate = "Candidate bindings");

	//! Generate an error message in the form of "{message_prefix}: nearest_string, nearest_string2, ...
	//! Equivalent to calling TopNLevenshtein followed by CandidatesMessage
	DUCKDB_API static std::string CandidatesErrorMessage(const std::vector<std::string> &strings, std::string_view target,
	                                                std::string_view message_prefix, idx_t n = 5);

	//! Returns true if two null-terminated strings are equal or point to the same address.
	//! Returns false if only one of the strings is nullptr
	static bool Equals(const char *s1, const char *s2) {
		if (s1 == s2) {
			return true;
		}
		if (s1 == nullptr || s2 == nullptr) {
			return false;
		}
		return strcmp(s1, s2) == 0;
	}
	static bool Equals(std::string_view s1, std::string_view s2) {
		return s1 == s2;
	}
	static bool Equals(std::string_view s1, const char *s2);
	static bool Equals(const char *s1, std::string_view s2) {
		return Equals(s2, s1);
	}
	static bool Equals(const std::string &s1, const char *s2) {
		return Equals(s1.c_str(), s2);
	}
	static bool Equals(const char *s1, const std::string &s2) {
		return Equals(s1, s2.c_str());
	}

	//! JSON method that parses a { string: value } JSON blob into a flat key -> value map. Nested objects/arrays are
	//! kept as their (re-serialized) JSON string value.
	//! NOTE: this method is not efficient
	//! NOTE: this method is used in Exception construction - as such it does NOT throw on invalid JSON, instead an
	//! empty map is returned
	DUCKDB_API static irs::containers::NodeHashMap<std::string, std::string> ParseJSONMap(std::string_view json, bool ignore_errors = false);

	//! JSON method that constructs a { string: value } JSON map
	//! This is the inverse of ParseJSONMap
	//! NOTE: this method is not efficient
	DUCKDB_API static std::string ExceptionToJSONMap(ExceptionType type, std::string_view message,
	                                            const irs::containers::NodeHashMap<std::string, std::string> &map);

	//! Transforms an unordered map to a JSON string
	DUCKDB_API static std::string ToJSONMap(const irs::containers::NodeHashMap<std::string, std::string> &map);

	DUCKDB_API static std::string ValidateJSON(const char *data, const idx_t &len);

	DUCKDB_API static std::string_view GetFileName(std::string_view file_path ABSL_ATTRIBUTE_LIFETIME_BOUND);
	DUCKDB_API static std::string_view GetFilePath(std::string_view file_path ABSL_ATTRIBUTE_LIFETIME_BOUND);
};

struct ToStringFormatter {
	void operator()(std::string *out, const auto &value) const {
		if constexpr (requires { value.ToString(); }) {
			out->append(value.ToString());
		} else {
			out->append(value->ToString());
		}
	}
};

} // namespace duckdb
