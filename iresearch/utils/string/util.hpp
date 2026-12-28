////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/base/attributes.h>
#include <absl/hash/internal/hash.h>

#include <cstring>
#include <set>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/error/parser_exception.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

struct string_t;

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
    throw InvalidInputException("Invalid input for binary digit: %s",
                                std::string_view(&c, 1));
  }

  static bool CharacterIsNewline(char c) { return c == '\n' || c == '\r'; }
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
  static bool FindNextPrefix(std::string& prefix);

  //! Repeat a string multiple times
  static std::string Repeat(std::string_view str, const idx_t n);

  //! Split the input string based on newline char
  static std::vector<std::string> Split(std::string_view str, char delimiter);

  //! Split the input string, ignore delimiters within parentheses. Note:
  //! leading/trailing spaces are NOT stripped
  static std::vector<std::string> SplitWithParentheses(std::string_view str,
                                                       char delimiter = ',',
                                                       char par_open = '(',
                                                       char par_close = ')');

  //! Read one quoted token with doubled-quote escaping. On failure, leave pos
  //! and result unchanged.
  static bool TryParseQuotedString(std::string_view str, idx_t& pos,
                                   std::string& result, char quote = '"');

  //! Encode special URL characters in a string
  static std::string URLEncode(std::string_view str, bool encode_slash = true);
  static idx_t URLEncodeSize(const char* input, idx_t input_size,
                             bool encode_slash = true);
  static void URLEncodeBuffer(const char* input, idx_t input_size, char* output,
                              bool encode_slash = true);
  //! Decode URL escape sequences (e.g. %20) in a string
  static std::string URLDecode(std::string_view str,
                               bool plus_to_space = false);
  static idx_t URLDecodeSize(const char* input, idx_t input_size,
                             bool plus_to_space = false);
  static void URLDecodeBuffer(const char* input, idx_t input_size, char* output,
                              bool plus_to_space = false);

  //! BOM skipping (https://en.wikipedia.org/wiki/Byte_order_mark)
  static void SkipBOM(const char* buffer_ptr, const idx_t& buffer_size,
                      idx_t& buffer_pos);
  static bool StartsWithBOM(std::string_view text) {
    return text.starts_with("\xEF\xBB\xBF");
  }

  static idx_t ToUnsigned(std::string_view str);
  static int64_t ToSigned(std::string_view str);

  //! Return a string that formats the give number of bytes
  static std::string BytesToHumanReadableString(idx_t bytes,
                                                idx_t multiplier = 1024);
  static std::string FormatTiming(double seconds);
  //! Remove the redundant outer pair of parentheses wrapping an expression,
  //! e.g. "(a >= 1)" -> "a >= 1".
  static std::string StripOuterParens(std::string text);

  static std::string TryParseFormattedBytes(const std::string& arg,
                                            idx_t& result);

  static idx_t ParseFormattedBytes(const std::string& arg);

  //! Convert a string to Title Case
  static std::string Title(std::string_view str);

  static bool IsLower(std::string_view str);
  static bool IsUpper(std::string_view str);

  //! Case insensitive hash
  static uint64_t CIHash(std::string_view str) {
    return StringUtil::CIHash(str.data(), str.size());
  }
  static uint64_t CIHash(const char* str, idx_t size) {
    return absl::hash_internal::CaseInsensitiveHash64(str, size);
  }

  //! Case insensitive compare
  static bool CILessThan(std::string_view l1, std::string_view l2);

  //! Format a string using printf semantics
  template<typename... ARGS>
  static std::string Format(std::string_view fmt_str, const ARGS&... params) {
    return Exception::ConstructMessage(fmt_str, params...);
  }

  //! Split the input string into a vector of strings based on the split string
  static std::vector<std::string> Split(std::string_view input,
                                        std::string_view split);

  //! Remove the all chars from chars_to_trim char in the right end of the
  //! string
  static void RTrim(std::string& str, std::string_view chars_to_trim);

  static constexpr double kSimilarityThreshold = 0.5;

  //! Get the top-n strings (sorted by the given score distance) from a set of
  //! scores. The scores should be normalized between 0.0 and 1.0, where 1.0 is
  //! the highest score At least one entry is returned (if there is one).
  //! Strings are only returned if they have a score higher than the threshold.
  static std::vector<std::string> TopNStrings(
    std::vector<std::pair<std::string, double>> scores, idx_t n = 5,
    double threshold = kSimilarityThreshold);
  //! DEPRECATED: old TopNStrings method that uses the levenshtein distance
  //! metric instead of the normalized 0.0 - 1.0 rating
  static std::vector<std::string> TopNStrings(
    std::span<const std::pair<std::string, idx_t>> scores, idx_t n = 5,
    idx_t threshold = 5);
  //! Computes the levenshtein distance of each string in strings, and compares
  //! it to target, then returns TopNStrings with the given params.
  static std::vector<std::string> TopNLevenshtein(
    std::span<const std::string> strings, std::string_view target, idx_t n = 5,
    idx_t threshold = 5);
  //! Computes the jaro winkler distance of each string in strings, and compares
  //! it to target, then returns TopNStrings with the given params.
  static std::vector<std::string> TopNJaroWinkler(
    std::span<const std::string> strings, std::string_view target, idx_t n = 5,
    double threshold = kSimilarityThreshold);
  static std::string CandidatesMessage(
    std::span<const std::string> candidates,
    std::string_view candidate = "Candidate bindings");

  //! Generate an error message in the form of "{message_prefix}:
  //! nearest_string, nearest_string2, ... Equivalent to calling TopNLevenshtein
  //! followed by CandidatesMessage
  static std::string CandidatesErrorMessage(
    std::span<const std::string> strings, std::string_view target,
    std::string_view message_prefix, idx_t n = 5);

  //! JSON method that parses a { string: value } JSON blob into a flat key ->
  //! value map. Nested objects/arrays are kept as their (re-serialized) JSON
  //! string value. NOTE: this method is not efficient NOTE: this method is used
  //! in Exception construction - as such it does NOT throw on invalid JSON,
  //! instead an empty map is returned
  static irs::containers::FlatHashMap<std::string, std::string> ParseJSONMap(
    std::string_view json, bool ignore_errors = false);

  //! JSON method that constructs a { string: value } JSON map
  //! This is the inverse of ParseJSONMap
  //! NOTE: this method is not efficient
  static std::string ExceptionToJSONMap(
    ExceptionType type, std::string_view message,
    const irs::containers::FlatHashMap<std::string, std::string>& map);

  //! Transforms an unordered map to a JSON string
  static std::string ToJSONMap(
    const irs::containers::FlatHashMap<std::string, std::string>& map);

  static std::string ValidateJSON(const char* data, const idx_t& len);

  static std::string_view GetFileName(
    std::string_view file_path ABSL_ATTRIBUTE_LIFETIME_BOUND);
  static std::string_view GetFilePath(
    std::string_view file_path ABSL_ATTRIBUTE_LIFETIME_BOUND);
};

struct ToStringFormatter {
  void operator()(std::string* out, const auto& value) const {
    if constexpr (requires { value.ToString(); }) {
      out->append(value.ToString());
    } else {
      out->append(value->ToString());
    }
  }
};

}  // namespace duckdb
