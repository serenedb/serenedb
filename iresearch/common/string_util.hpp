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
#include "iresearch/common/pair.hpp"
#include "iresearch/common/set.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/unordered_map.hpp"
#include "iresearch/common/exception/parser_exception.hpp"

#include <absl/hash/internal/hash.h>
#include <absl/strings/match.h>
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
	static string GenerateRandomName(idx_t length = 16);

	static uint8_t GetHexValue(char c);
	static bool CharacterIsHex(char c);

	static uint8_t GetBinaryValue(char c) {
		if (c >= '0' && c <= '1') {
			return UnsafeNumericCast<uint8_t>(c - '0');
		}
		throw InvalidInputException("Invalid input for binary digit: %s", string(1, c));
	}

	static bool CharacterIsSpace(char c) {
		return c == ' ' || (c >= '\t' && c <= '\r');
	}
	static bool CharacterIsNewline(char c) {
		return c == '\n' || c == '\r';
	}
	static bool CharacterIsDigit(char c) {
		return c >= '0' && c <= '9';
	}
	static char CharacterToUpper(char c) {
		if (c >= 'a' && c <= 'z') {
			return UnsafeNumericCast<char>(c - ('a' - 'A'));
		}
		return c;
	}
	static char CharacterToLower(char c) {
		if (c >= 'A' && c <= 'Z') {
			return UnsafeNumericCast<char>(c + ('a' - 'A'));
		}
		return c;
	}
	static bool CharacterIsAlpha(char c) {
		return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
	}
	static bool CharacterIsAlphaNumeric(char c) {
		return CharacterIsAlpha(c) || CharacterIsDigit(c);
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

	template <class TO>
	static vector<TO> ConvertStrings(const vector<string> &strings) {
		vector<TO> result;
		for (auto &string : strings) {
			result.emplace_back(string);
		}
		return result;
	}

	static vector<SQLIdentifier> ConvertToSQLIdentifiers(const vector<string> &strings) {
		return ConvertStrings<SQLIdentifier>(strings);
	}

	static vector<SQLString> ConvertToSQLStrings(const vector<string> &strings) {
		return ConvertStrings<SQLString>(strings);
	}

	//! Returns true if the needle string exists in the haystack
	DUCKDB_API static bool Contains(std::string_view haystack, std::string_view needle);
	DUCKDB_API static bool Contains(std::string_view haystack, char needle_char);

	//! Returns the position of needle string within the haystack
	DUCKDB_API static optional_idx Find(std::string_view haystack, std::string_view needle);

	//! Returns true if the target string starts with the given prefix
	DUCKDB_API static bool StartsWith(std::string_view str, std::string_view prefix);

	//! Returns true if the target string ends with the given suffix
	DUCKDB_API static bool EndsWith(std::string_view str, std::string_view suffix);

	//! Returns the size in bytes of the longest common prefix
	DUCKDB_API static idx_t GetCommonPrefixSize(std::string_view left, std::string_view right);

	//! Replaces a prefix with its exclusive upper bound in byte order
	DUCKDB_API static bool FindNextPrefix(string &prefix);

	//! Repeat a string multiple times
	DUCKDB_API static string Repeat(std::string_view str, const idx_t n);

	//! Split the input string based on newline char
	DUCKDB_API static vector<string> Split(std::string_view str, char delimiter);

	//! Split the input string, ignore delimiters within parentheses. Note: leading/trailing spaces are NOT stripped
	DUCKDB_API static vector<string> SplitWithParentheses(std::string_view str, char delimiter = ',',
	                                                      char par_open = '(', char par_close = ')');

	//! Split the input string along a quote. Note that any escaping is NOT supported.
	DUCKDB_API static vector<string> SplitWithQuote(std::string_view str, char delimiter = ',', char quote = '"');
	//! Read one quoted token with doubled-quote escaping. On failure, leave pos and result unchanged.
	DUCKDB_API static bool TryParseQuotedString(std::string_view str, idx_t &pos, string &result, char quote = '"');

	//! Join multiple strings into one string. Components are concatenated by the given separator
	DUCKDB_API static string Join(const vector<string> &input, std::string_view separator);
	DUCKDB_API static string Join(const vector<Identifier> &input, const string &separator);
	DUCKDB_API static string Join(const set<string> &input, std::string_view separator);

	//! Join container elements transformed to strings using the given separator
	template <class CONTAINER, class FUNC>
	static string Join(const CONTAINER &input, std::string_view separator, const FUNC &f) {
		string result;
		bool first = true;
		for (const auto &entry : input) {
			if (!first) {
				result += separator;
			}
			result += f(entry);
			first = false;
		}
		return result;
	}

	//! Encode special URL characters in a string
	DUCKDB_API static string URLEncode(std::string_view str, bool encode_slash = true);
	DUCKDB_API static idx_t URLEncodeSize(const char *input, idx_t input_size, bool encode_slash = true);
	DUCKDB_API static void URLEncodeBuffer(const char *input, idx_t input_size, char *output, bool encode_slash = true);
	//! Decode URL escape sequences (e.g. %20) in a string
	DUCKDB_API static string URLDecode(std::string_view str, bool plus_to_space = false);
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
	DUCKDB_API static double ToDouble(std::string_view str);

	template <class T>
	static string ToString(const vector<T> &input, std::string_view separator) {
		vector<string> input_list;
		for (auto &i : input) {
			input_list.push_back(i.ToString());
		}
		return StringUtil::Join(input_list, separator);
	}

	//! Join multiple items of container with given size, transformed to string
	//! using function, into one string using the given separator
	template <typename C, typename S, typename FUNC>
	static string Join(const C &input, S count, std::string_view separator, FUNC f) {
		// The result
		std::string result;

		// If the input isn't empty, append the first element. We do this so we
		// don't need to introduce an if into the loop.
		if (count > 0) {
			result += f(input[0]);
		}

		// Append the remaining input components, after the first
		for (size_t i = 1; i < count; i++) {
			result += separator;
			result += f(input[i]);
		}

		return result;
	}

	//! Return a string that formats the give number of bytes
	DUCKDB_API static string BytesToHumanReadableString(idx_t bytes, idx_t multiplier = 1024);
	DUCKDB_API static string FormatTiming(double seconds);
	//! Remove the redundant outer pair of parentheses wrapping an expression, e.g. "(a >= 1)" -> "a >= 1".
	DUCKDB_API static string StripOuterParens(string text);

	DUCKDB_API static string TryParseFormattedBytes(const string &arg, idx_t &result);

	DUCKDB_API static idx_t ParseFormattedBytes(const string &arg);

	//! Convert a string to UPPERCASE
	DUCKDB_API static string Upper(std::string_view str);

	//! Convert a string to lowercase
	DUCKDB_API static string Lower(std::string_view str);

	//! Convert a string to Title Case
	DUCKDB_API static string Title(std::string_view str);

	DUCKDB_API static bool IsLower(std::string_view str);
	DUCKDB_API static bool IsUpper(std::string_view str);

	//! Case insensitive hash
	static uint64_t CIHash(std::string_view str) {
		return StringUtil::CIHash(str.data(), str.size());
	}
	static uint64_t CIHash(const char *str, idx_t size) {
		return absl::hash_internal::CaseInsensitiveHash64(str, size);
	}

	//! Case insensitive equals
	static bool CIEquals(std::string_view l1, std::string_view l2) {
		return absl::EqualsIgnoreCase(l1, l2);
	}

	//! Case insensitive equals (null-terminated strings)
	static bool CIEquals(const char *l1, idx_t l1_size, const char *l2, idx_t l2_size) {
		return absl::EqualsIgnoreCase({l1, l1_size}, {l2, l2_size});
	}

	//! Case insensitive starts-with
	static bool CIStartsWith(std::string_view str, std::string_view prefix) {
		return absl::StartsWithIgnoreCase(str, prefix);
	}

	//! Case insensitive ends-with
	static bool CIEndsWith(std::string_view str, std::string_view suffix) {
		return absl::EndsWithIgnoreCase(str, suffix);
	}

	//! Case insensitive compare
	DUCKDB_API static bool CILessThan(std::string_view l1, std::string_view l2);

	//! Case insensitive find, returns DConstants::INVALID_INDEX if not found
	DUCKDB_API static idx_t CIFind(const vector<string> &vec, std::string_view str);
	DUCKDB_API static idx_t CIFind(const vector<Identifier> &vec, const Identifier &str);

	//! Format a string using printf semantics
	template <typename... ARGS>
	static string Format(std::string_view fmt_str, const ARGS &...params) {
		return Exception::ConstructMessage(fmt_str, params...);
	}

	//! Split the input string into a vector of strings based on the split string
	DUCKDB_API static vector<string> Split(std::string_view input, std::string_view split);

	//! Remove the whitespace char in the left end of the string
	DUCKDB_API static void LTrim(string &str);
	//! Remove the whitespace char in the right end of the string
	DUCKDB_API static void RTrim(string &str);
	//! Remove the all chars from chars_to_trim char in the right end of the string
	DUCKDB_API static void RTrim(string &str, std::string_view chars_to_trim);
	//! Remove the whitespace char in the left and right end of the string
	DUCKDB_API static void Trim(string &str);

	DUCKDB_API static string Replace(string source, std::string_view from, std::string_view to);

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
	DUCKDB_API static double SimilarityRating(const Identifier &s1, const Identifier &s2);
	//! Get the top-n strings (sorted by the given score distance) from a set of scores.
	//! The scores should be normalized between 0.0 and 1.0, where 1.0 is the highest score
	//! At least one entry is returned (if there is one).
	//! Strings are only returned if they have a score higher than the threshold.
	DUCKDB_API static vector<string> TopNStrings(vector<pair<string, double>> scores, idx_t n = 5,
	                                             double threshold = 0.5);
	//! DEPRECATED: old TopNStrings method that uses the levenshtein distance metric instead of the normalized 0.0 - 1.0
	//! rating
	DUCKDB_API static vector<string> TopNStrings(const vector<pair<string, idx_t>> &scores, idx_t n = 5,
	                                             idx_t threshold = 5);
	//! Computes the levenshtein distance of each string in strings, and compares it to target, then returns TopNStrings
	//! with the given params.
	DUCKDB_API static vector<string> TopNLevenshtein(const vector<string> &strings, std::string_view target,
	                                                 idx_t n = 5, idx_t threshold = 5);
	//! Computes the jaro winkler distance of each string in strings, and compares it to target, then returns
	//! TopNStrings with the given params.
	DUCKDB_API static vector<string> TopNJaroWinkler(const vector<string> &strings, std::string_view target,
	                                                 idx_t n = 5, double threshold = 0.5);
	DUCKDB_API static vector<string> TopNJaroWinkler(const vector<string> &strings, const Identifier &target,
	                                                 idx_t n = 5, double threshold = 0.5);
	DUCKDB_API static string CandidatesMessage(const vector<string> &candidates,
	                                           std::string_view candidate = "Candidate bindings");

	//! Generate an error message in the form of "{message_prefix}: nearest_string, nearest_string2, ...
	//! Equivalent to calling TopNLevenshtein followed by CandidatesMessage
	DUCKDB_API static string CandidatesErrorMessage(const vector<string> &strings, std::string_view target,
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
	static bool Equals(const string &s1, const char *s2) {
		return Equals(s1.c_str(), s2);
	}
	static bool Equals(const char *s1, const string &s2) {
		return Equals(s1, s2.c_str());
	}
	static bool Equals(const string_t &s1, const char *s2);
	static bool Equals(const char *s1, const string_t &s2) {
		return Equals(s2, s1);
	}

	//! JSON method that parses a { string: value } JSON blob into a flat key -> value map. Nested objects/arrays are
	//! kept as their (re-serialized) JSON string value.
	//! NOTE: this method is not efficient
	//! NOTE: this method is used in Exception construction - as such it does NOT throw on invalid JSON, instead an
	//! empty map is returned
	DUCKDB_API static unordered_map<string, string> ParseJSONMap(std::string_view json, bool ignore_errors = false);

	//! JSON method that constructs a { string: value } JSON map
	//! This is the inverse of ParseJSONMap
	//! NOTE: this method is not efficient
	DUCKDB_API static string ExceptionToJSONMap(ExceptionType type, std::string_view message,
	                                            const unordered_map<string, string> &map);

	//! Transforms an unordered map to a JSON string
	DUCKDB_API static string ToJSONMap(const unordered_map<string, string> &map);

	DUCKDB_API static string ValidateJSON(const char *data, const idx_t &len);

	DUCKDB_API static string GetFileName(std::string_view file_path);
	DUCKDB_API static string GetFileExtension(std::string_view file_name);
	DUCKDB_API static string GetFileStem(std::string_view file_name);
	DUCKDB_API static string GetFilePath(std::string_view file_path);

	struct EnumStringLiteral {
		uint32_t number;
		const char *string;
	};

	DUCKDB_API static uint32_t StringToEnum(const EnumStringLiteral enum_list[], idx_t enum_count,
	                                        const char *enum_name, std::string_view str_value);
	DUCKDB_API static const char *EnumToString(const EnumStringLiteral enum_list[], idx_t enum_count,
	                                           const char *enum_name, uint32_t enum_value);
};
} // namespace duckdb
