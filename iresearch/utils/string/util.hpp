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
#include <absl/strings/ascii.h>

#include <cstring>
#include <set>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

/**
 * String Utility Functions
 * Note that these are not the most efficient implementations (i.e., they copy
 * memory) and therefore they should only be used for debug messages and other
 * such things.
 */
class StringUtil {
 public:
  static bool CharacterIsNewline(char c) { return c == '\n' || c == '\r'; }
  static bool CharacterIsOperator(char c) {
    return absl::ascii_ispunct(c) && c != '_';
  }

  //! Replaces a prefix with its exclusive upper bound in byte order
  static bool FindNextPrefix(std::string& prefix);

  //! Repeat a string multiple times
  static std::string Repeat(std::string_view str, const idx_t n);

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

  //! Decode URL escape sequences (e.g. %20) in a string
  static std::string URLDecode(std::string_view str,
                               bool plus_to_space = false);
  static void CheckURLDecoded(std::string_view decoded, std::string_view input);

  //! The bytes of the byte order mark a text starts with, 0 without one
  static idx_t ByteOrderMarkSize(std::string_view text) {
    return text.starts_with("\xEF\xBB\xBF") ? 3 : 0;
  }

  static idx_t ToUnsigned(std::string_view str);

  //! Return a string that formats the give number of bytes
  static std::string BytesToHumanReadableString(idx_t bytes,
                                                idx_t multiplier = 1024);
  static std::string FormatTiming(double seconds);
  static void AppendDigitGroups(std::string& out, std::string_view digits,
                                char separator);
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

  static constexpr double kSimilarityThreshold = 0.5;

  //! The strings with the n highest scores, the highest first: at least one if
  //! there is any, and otherwise only those with a score of the threshold or
  //! more
  static std::vector<std::string> TopNStrings(
    std::vector<std::pair<std::string, double>> scores, idx_t n = 5,
    double threshold = kSimilarityThreshold);
  //! Computes the jaro winkler distance of each string in strings, and compares
  //! it to target, then returns TopNStrings with the given params.
  static std::vector<std::string> TopNJaroWinkler(
    std::span<const std::string> strings, std::string_view target, idx_t n = 5,
    double threshold = kSimilarityThreshold);
  static std::string CandidatesMessage(
    std::span<const std::string> candidates,
    std::string_view candidate = "Candidate bindings");
  static std::string DidYouMean(std::span<const std::string> names);

  //! The n strings closest to target by edit distance
  static std::vector<std::string> ClosestNames(
    std::span<const std::string> strings, std::string_view target, idx_t n = 5);
  //! CandidatesMessage with ClosestNames
  static std::string CandidatesErrorMessage(
    std::span<const std::string> strings, std::string_view target,
    std::string_view message_prefix, idx_t n = 5);

  //! JSON method that parses a { string: value } JSON blob into a flat key ->
  //! value map. Nested objects/arrays are kept as their (re-serialized) JSON
  //! string value. NOTE: this method is not efficient
  static irs::containers::FlatHashMap<std::string, std::string> ParseJSONMap(
    std::string_view json, bool ignore_errors = false);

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
