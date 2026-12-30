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

#include "iresearch/utils/string/util.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/internal/memutil.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <stdarg.h>
#include <string.h>

#include <algorithm>
#include <bit>
#include <cctype>
#include <cstdint>
#include <memory>
#include <ranges>
#include <stack>
#include <utility>

#include "fast_float/fast_float.h"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/bits/swar.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/distance/string_distance.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/error/parser_exception.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/icu/segment/case.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/math/random_engine.hpp"

namespace duckdb {

uint8_t StringUtil::GetHexValue(char c) {
  if (!absl::IsHexDigit(c)) {
    throw InvalidInputException("Invalid input for hex digit: %s",
                                std::string_view(&c, 1));
  }
  return static_cast<uint8_t>(absl::HexDigitValue(c));
}

idx_t StringUtil::ToUnsigned(std::string_view str) {
  uint64_t result;
  auto res =
    fast_float::from_chars(str.data(), str.data() + str.size(), result);
  if (res.ec != std::errc()) {
    throw InternalException("Could not parse '%s' as an unsigned integer", str);
  }
  return result;
}

int64_t StringUtil::ToSigned(std::string_view str) {
  int64_t result;
  auto res =
    fast_float::from_chars(str.data(), str.data() + str.size(), result);
  if (res.ec != std::errc()) {
    throw InternalException("Could not parse '%s' as a signed integer", str);
  }
  return result;
}

void StringUtil::RTrim(std::string& str, std::string_view chars_to_trim) {
  str.erase(find_if(str.rbegin(), str.rend(),
                    [&chars_to_trim](char ch) {
                      return chars_to_trim.find(ch) == std::string::npos;
                    })
              .base(),
            str.end());
}

bool StringUtil::FindNextPrefix(std::string& prefix) {
  for (idx_t idx = prefix.size(); idx > 0; idx--) {
    auto byte = static_cast<uint8_t>(prefix[idx - 1]);
    if (byte == 0xFF) {
      continue;
    }
    prefix[idx - 1] = static_cast<char>(byte + 1);
    prefix.resize(idx);
    return true;
  }
  return false;
}

std::string StringUtil::Repeat(std::string_view str, idx_t n) {
  return absl::StrJoin(std::views::repeat(str, n), "");
}

namespace string_util_internal {

inline void SkipSpaces(std::string_view str, idx_t& index) {
  while (index < str.size() && absl::ascii_isspace(str[index])) {
    index++;
  }
}

inline void ConsumeLetter(std::string_view str, idx_t& index, char expected) {
  if (index >= str.size() || str[index] != expected) {
    throw ParserException("Invalid quoted list: %s", str);
  }

  index++;
}

template<typename F>
inline void TakeWhile(std::string_view str, idx_t& index, const F& cond,
                      std::string& taker) {
  while (index < str.size() && cond(str[index])) {
    taker.push_back(str[index]);
    index++;
  }
}

inline std::string TakePossiblyQuotedItem(std::string_view str, idx_t& index,
                                          char delimiter, char quote) {
  std::string entry;

  if (str[index] == quote) {
    index++;
    TakeWhile(str, index, [quote](char c) { return c != quote; }, entry);
    ConsumeLetter(str, index, quote);
  } else {
    TakeWhile(
      str, index,
      [delimiter, quote](char c) {
        return c != delimiter && c != quote && !absl::ascii_isspace(c);
      },
      entry);
  }

  return entry;
}

}  // namespace string_util_internal

bool StringUtil::TryParseQuotedString(std::string_view str, idx_t& pos,
                                      std::string& result, char quote) {
  if (pos >= str.size() || str[pos] != quote) {
    return false;
  }
  const auto start = pos + 1;
  idx_t escaped = 0;
  for (idx_t end = start; end < str.size(); ++end) {
    if (str[end] != quote) {
      continue;
    }
    if (end + 1 < str.size() && str[end + 1] == quote) {
      ++escaped;
      ++end;
      continue;
    }
    const auto body = str.substr(start, end - start);
    if (!escaped) {
      result.assign(body);
    } else {
      const auto length = body.size() - escaped;
      result.resize_and_overwrite(length, [&](char* out, size_t n) {
        for (size_t i = 0; i < body.size(); ++i) {
          *out++ = body[i];
          if (body[i] == quote) {
            ++i;
          }
        }
        return n;
      });
    }
    pos = end + 1;
    return true;
  }
  return false;
}

std::vector<std::string> StringUtil::SplitWithParentheses(std::string_view str,
                                                          char delimiter,
                                                          char par_open,
                                                          char par_close) {
  std::vector<std::string> result;
  std::string current;
  std::stack<char> parentheses;

  for (size_t i = 0; i < str.size(); ++i) {
    char ch = str[i];

    // stack to keep track if we are within parentheses
    if (ch == par_open) {
      parentheses.push(ch);
    }
    if (ch == par_close) {
      if (!parentheses.empty()) {
        parentheses.pop();
      } else {
        throw InvalidInputException("Incongruent parentheses in string: '%s'",
                                    str);
      }
    }
    // split if not within parentheses
    if (parentheses.empty() && ch == delimiter) {
      result.push_back(current);
      current.clear();
    } else {
      current += ch;
    }
  }
  // Add the last segment
  if (!current.empty()) {
    result.push_back(current);
  }
  if (!parentheses.empty()) {
    throw InvalidInputException("Incongruent parentheses in string: '%s'", str);
  }
  return result;
}

std::string StringUtil::BytesToHumanReadableString(idx_t bytes,
                                                   idx_t multiplier) {
  D_ASSERT(multiplier == 1000 || multiplier == 1024);
  idx_t array[6] = {};
  const char* unit[2][6] = {{"bytes", "KiB", "MiB", "GiB", "TiB", "PiB"},
                            {"bytes", "kB", "MB", "GB", "TB", "PB"}};

  const int sel = (multiplier == 1000);

  array[0] = bytes;
  for (idx_t i = 1; i < 6; i++) {
    array[i] = array[i - 1] / multiplier;
    array[i - 1] %= multiplier;
  }

  for (idx_t i = 5; i >= 1; i--) {
    if (array[i]) {
      // Map 0 -> 0 and (multiplier-1) -> 9
      idx_t fractional_part = (array[i - 1] * 10) / multiplier;
      return absl::StrCat(array[i], ".", fractional_part, " ", unit[sel][i]);
    }
  }

  return absl::StrCat(array[0], bytes == 1 ? " byte" : " bytes");
}

std::string StringUtil::FormatTiming(double seconds) {
  if (seconds >= 1.0) {
    return StringUtil::Format("%.2fs", seconds);
  }
  if (seconds >= 0.001) {
    return StringUtil::Format("%.1fms", seconds * 1000.0);
  }
  return StringUtil::Format("%.0fµs", seconds * 1000000.0);
}

std::string StringUtil::StripOuterParens(std::string text) {
  while (text.size() >= 2 && text.front() == '(' && text.back() == ')') {
    idx_t depth = 0;
    bool in_quote = false;
    bool wraps = true;
    for (idx_t i = 0; i < text.size(); i++) {
      char c = text[i];
      if (c == '\'') {
        in_quote = !in_quote;
        continue;
      }
      if (in_quote) {
        continue;
      }
      if (c == '(') {
        depth++;
      } else if (c == ')') {
        depth--;
        if (depth == 0 && i + 1 != text.size()) {
          wraps = false;
          break;
        }
      }
    }
    if (!wraps || depth != 0 || in_quote) {
      break;
    }
    text = text.substr(1, text.size() - 2);
  }
  return text;
}

std::string StringUtil::TryParseFormattedBytes(const std::string& arg,
                                               idx_t& result) {
  // split based on the number/non-number
  idx_t idx = 0;
  while (absl::ascii_isspace(arg[idx])) {
    idx++;
  }
  idx_t num_start = idx;
  while ((arg[idx] >= '0' && arg[idx] <= '9') || arg[idx] == '.' ||
         arg[idx] == 'e' || arg[idx] == 'E' || arg[idx] == '-') {
    idx++;
  }
  if (idx == num_start) {
    return "Memory must have a number (e.g. 1GB)";
  }
  auto number = std::string_view(arg).substr(num_start, idx - num_start);

  // try to parse the number
  double limit;
  bool success = TryCast::Operation<string_t, double>(string_t{number}, limit);
  if (!success) {
    return absl::StrCat("Invalid memory limit: '", number, "'");
  }

  // now parse the memory limit unit (e.g. bytes, gb, etc)
  while (absl::ascii_isspace(arg[idx])) {
    idx++;
  }
  idx_t start = idx;
  while (idx < arg.size() && !absl::ascii_isspace(arg[idx])) {
    idx++;
  }

  if (limit < 0) {
    return "Memory cannot be negative";
  }

  std::string unit =
    absl::AsciiStrToLower(std::string_view(arg).substr(start, idx - start));
  idx_t multiplier;
  if (unit == "byte" || unit == "bytes" || unit == "b") {
    multiplier = 1;
  } else if (unit == "kilobyte" || unit == "kilobytes" || unit == "kb" ||
             unit == "k") {
    multiplier = 1000LL;
  } else if (unit == "megabyte" || unit == "megabytes" || unit == "mb" ||
             unit == "m") {
    multiplier = 1000LL * 1000LL;
  } else if (unit == "gigabyte" || unit == "gigabytes" || unit == "gb" ||
             unit == "g") {
    multiplier = 1000LL * 1000LL * 1000LL;
  } else if (unit == "terabyte" || unit == "terabytes" || unit == "tb" ||
             unit == "t") {
    multiplier = 1000LL * 1000LL * 1000LL * 1000LL;
  } else if (unit == "kib") {
    multiplier = 1024LL;
  } else if (unit == "mib") {
    multiplier = 1024LL * 1024LL;
  } else if (unit == "gib") {
    multiplier = 1024LL * 1024LL * 1024LL;
  } else if (unit == "tib") {
    multiplier = 1024LL * 1024LL * 1024LL * 1024LL;
  } else {
    return absl::StrCat("Unknown unit for memory: '", unit,
                        "' (expected: KB, MB, GB, TB for 1000^i units or KiB, "
                        "MiB, GiB, TiB for 1024^i units)");
  }

  // Make sure the result is not greater than `idx_t` max value
  constexpr double max_value =
    static_cast<double>(std::numeric_limits<idx_t>::max());
  const double double_multiplier = static_cast<double>(multiplier);

  // double(idx_max) rounds up to 2^64, so the product itself has to be strictly
  // below it
  const double bytes = double_multiplier * limit;
  if (!(bytes < max_value)) {
    return "Memory value out of range: value is too large";
  }

  result = LossyNumericCast<idx_t>(bytes);
  return std::string();
}

idx_t StringUtil::ParseFormattedBytes(const std::string& arg) {
  idx_t result;
  const std::string error = TryParseFormattedBytes(arg, result);
  if (!error.empty()) {
    throw InvalidInputException(error);
  }
  return result;
}

std::string StringUtil::Title(std::string_view str) {
  std::string copy;
  bool first_character = true;
  for (auto c : str) {
    bool is_alpha = absl::ascii_isalpha(c);
    if (is_alpha) {
      if (first_character) {
        copy += absl::ascii_toupper(c);
        first_character = false;
      } else {
        copy += absl::ascii_tolower(c);
      }
    } else {
      first_character = true;
      copy += c;
    }
  }
  return copy;
}

template<bool LOWER>
static bool IsFolded(std::string_view str) {
  using Bytes = irs::simd::U8x16;
  const auto is_folded = [](const Bytes& bytes) {
    return !irs::simd::AnyLane(
      irs::analysis::casing::CaseConvertAscii<LOWER>(bytes) != bytes);
  };
  while (str.size() > SwarEnds::MAX_TEXT_SIZE) {
    if (!is_folded(irs::simd::Load<Bytes>(str.data()))) {
      return false;
    }
    str.remove_prefix(sizeof(Bytes));
  }
  return is_folded(std::bit_cast<Bytes>(SwarEnds(str)));
}

bool StringUtil::IsLower(std::string_view str) { return IsFolded<true>(str); }

bool StringUtil::IsUpper(std::string_view str) { return IsFolded<false>(str); }

bool StringUtil::CILessThan(std::string_view s1, std::string_view s2) {
  const auto size = std::min(s1.size(), s2.size());
  const auto r = absl::strings_internal::memcasecmp(s1.data(), s2.data(), size);
  return r != 0 ? r < 0 : s1.size() < s2.size();
}

std::vector<std::string> StringUtil::Split(std::string_view str,
                                           char delimiter) {
  std::vector<std::string> result = absl::StrSplit(str, delimiter);
  // getline semantics: interior empty fields are kept, but an empty input
  // yields no field at all and a trailing delimiter does not add one
  if (!result.empty() && result.back().empty()) {
    result.pop_back();
  }
  return result;
}

std::vector<std::string> StringUtil::Split(std::string_view input,
                                           std::string_view split) {
  std::vector<std::string> result =
    absl::StrSplit(input, split, absl::SkipEmpty());
  if (result.empty()) {
    result.emplace_back(input);
  }
  return result;
}

std::vector<std::string> StringUtil::TopNStrings(
  std::vector<std::pair<std::string, double>> scores, idx_t n,
  double threshold) {
  if (scores.empty()) {
    return std::vector<std::string>();
  }
  absl::c_stable_sort(scores,
                      [](const std::pair<std::string, double>& a,
                         const std::pair<std::string, double>& b) -> bool {
                        if (a.second != b.second) {
                          return a.second > b.second;
                        }
                        return StringUtil::CILessThan(a.first, b.first);
                      });
  std::vector<std::string> result;
  result.push_back(scores[0].first);
  for (idx_t i = 1; i < std::min<idx_t>(scores.size(), n); i++) {
    if (scores[i].second < threshold) {
      break;
    }
    result.push_back(scores[i].first);
  }
  return result;
}

static double NormalizeScore(idx_t score, idx_t max_score) {
  return 1.0 - static_cast<double>(score) / static_cast<double>(max_score);
}

std::vector<std::string> StringUtil::TopNStrings(
  std::span<const std::pair<std::string, idx_t>> scores, idx_t n,
  idx_t threshold) {
  // obtain the max score to normalize
  idx_t max_score = threshold;
  for (auto& score : scores) {
    if (score.second > max_score) {
      max_score = score.second;
    }
  }

  // normalize
  std::vector<std::pair<std::string, double>> normalized_scores;
  for (auto& score : scores) {
    normalized_scores.push_back(
      std::make_pair(score.first, NormalizeScore(score.second, max_score)));
  }
  return TopNStrings(std::move(normalized_scores), n,
                     NormalizeScore(threshold, max_score));
}

std::vector<std::string> StringUtil::TopNLevenshtein(
  std::span<const std::string> strings, std::string_view target, idx_t n,
  idx_t threshold) {
  std::vector<std::pair<std::string, idx_t>> scores;
  scores.reserve(strings.size());
  idx_t best = std::numeric_limits<idx_t>::max();
  for (const std::string_view str : strings) {
    const idx_t limit = std::max(best, threshold);
    const idx_t score =
      irs::EditDistance(irs::kLcs, irs::TextUnit::ByteToLower,
                        str.substr(0, target.size()), target, limit);
    if (score <= limit) {
      scores.emplace_back(str, score);
      best = std::min(best, score);
    }
  }
  return TopNStrings(scores, n, threshold);
}

std::vector<std::string> StringUtil::TopNJaroWinkler(
  std::span<const std::string> strings, std::string_view target, idx_t n,
  double threshold) {
  const auto lower_target = absl::AsciiStrToLower(target);
  std::vector<std::pair<std::string, double>> scores;
  scores.reserve(strings.size());
  double best = 0;
  for (const std::string_view str : strings) {
    const double cutoff = std::min(best, threshold);
    const double score = irs::JaroSimilarity(
      irs::JaroMetric::JaroWinkler, irs::TextUnit::Character,
      absl::AsciiStrToLower(str), lower_target, cutoff);
    if (score >= cutoff) {
      scores.emplace_back(str, score);
      best = std::max(best, score);
    }
  }
  return TopNStrings(std::move(scores), n, threshold);
}

std::string StringUtil::CandidatesMessage(
  std::span<const std::string> candidates, std::string_view candidate) {
  if (candidates.empty()) {
    return {};
  }
  return absl::StrCat(
    "\n", candidate, ": ",
    absl::StrJoin(candidates, ", ",
                  [](std::string* out, const std::string& entry) {
                    absl::StrAppend(out, "\"", entry, "\"");
                  }));
}

std::string StringUtil::CandidatesErrorMessage(
  std::span<const std::string> strings, std::string_view target,
  std::string_view message_prefix, idx_t n) {
  auto closest_strings = StringUtil::TopNLevenshtein(strings, target, n);
  return StringUtil::CandidatesMessage(closest_strings, message_prefix);
}

//! Converts a single JSON value to its string representation: scalars become
//! their literal value, nested objects/arrays are re-serialized as a JSON
//! string.
static std::string JSONValueToString(std::string_view json, JSONValue value) {
  switch (value.GetType()) {
    case JSONValueType::STRING:
      return std::string(value.GetString());
    case JSONValueType::BOOLEAN:
      return value.GetBoolean() ? "true" : "false";
    case JSONValueType::UNSIGNED_INTEGER:
      return absl::StrCat(value.GetUnsignedInteger());
    case JSONValueType::SIGNED_INTEGER:
      return absl::StrCat(value.GetSignedInteger());
    case JSONValueType::DOUBLE:
    case JSONValueType::RAW:
      return absl::StrFormat("%f", value.GetDouble());
    case JSONValueType::JSON_NULL:
      return "null";
    case JSONValueType::OBJECT:
    case JSONValueType::ARRAY:
      return value.ToString(JSONWriteFlags::ALLOW_INVALID_UNICODE);
    default:
      throw SerializationException("Failed to parse JSON string: %s", json);
  }
}

irs::containers::FlatHashMap<std::string, std::string> StringUtil::ParseJSONMap(
  std::string_view json, bool ignore_errors) {
  irs::containers::FlatHashMap<std::string, std::string> result;
  if (json.empty()) {
    return result;
  }
  JSONParseError error;
  auto doc = JSONDocument::TryParse(json.data(), json.size(), error,
                                    JSONReadFlags::ALLOW_INVALID_UNICODE);
  if (!doc) {
    if (ignore_errors) {
      return result;
    }
    throw SerializationException("Failed to parse JSON string: %s", json);
  }
  auto root = doc->GetRoot();
  if (!root.IsObject()) {
    if (ignore_errors) {
      return result;
    }
    throw SerializationException("Failed to parse JSON string: %s", json);
  }
  root.IterateObject([&](std::string_view key, JSONValue value) {
    result[key] = JSONValueToString(json, value);
  });
  return result;
}

std::string StringUtil::ToJSONMap(
  const irs::containers::FlatHashMap<std::string, std::string>& map) {
  JSONStringWriter writer(JSONWriteFlags::ALLOW_INVALID_UNICODE);
  writer.StartObject();
  for (auto& entry : map) {
    writer.Key(entry.first);
    writer.String(entry.second);
  }
  writer.EndObject();
  return writer.ToString();
}

std::string StringUtil::ValidateJSON(const char* data, const idx_t& len) {
  thread_local JSONTreeParser parser(JSON_TYPE_READ_FLAGS);
  JSONParseError error;
  if (!parser.IsValid(data, len, error)) {
    return absl::StrCat("Malformed JSON at byte ", error.position,
                        " of input: ", error.message, ". Input: \"",
                        std::string_view(data, len), "\"");
  }
  return std::string();
}

std::string StringUtil::ExceptionToJSONMap(
  ExceptionType type, std::string_view message,
  const irs::containers::FlatHashMap<std::string, std::string>& map) {
  D_ASSERT(map.find("exception_type") == map.end());
  D_ASSERT(map.find("exception_message") == map.end());

  JSONStringWriter writer(JSONWriteFlags::ALLOW_INVALID_UNICODE);
  writer.StartObject();
  writer.Key("exception_type");
  writer.String(Exception::ExceptionTypeToString(type));
  writer.Key("exception_message");
  writer.String(message);
  for (auto& entry : map) {
    writer.Key(entry.first);
    writer.String(entry.second);
  }
  writer.EndObject();
  return writer.ToString();
}

std::string_view StringUtil::GetFileName(std::string_view file_path) {
  idx_t pos = file_path.find_last_of("/\\");
  if (pos == std::string::npos) {
    return file_path;
  }
  auto end = file_path.size() - 1;

  // If the rest of the string is just slashes or dots, trim them
  if (file_path.find_first_not_of("/\\.", pos) == std::string::npos) {
    // Trim the trailing slashes and dots
    while (end > 0 && (file_path[end] == '/' || file_path[end] == '.' ||
                       file_path[end] == '\\')) {
      end--;
    }

    // Now find the next slash
    pos = file_path.find_last_of("/\\", end);
    if (pos == std::string::npos) {
      return file_path.substr(0, end + 1);
    }
  }

  return file_path.substr(pos + 1, end - pos);
}

std::string_view StringUtil::GetFilePath(std::string_view file_path) {
  // Trim the trailing slashes
  auto end = file_path.size() - 1;
  while (end > 0 && (file_path[end] == '/' || file_path[end] == '\\')) {
    end--;
  }

  auto pos = file_path.find_last_of("/\\", end);
  if (pos == std::string::npos) {
    return "";
  }

  while (pos > 0 && (file_path[pos] == '/' || file_path[pos] == '\\')) {
    pos--;
  }

  return file_path.substr(0, pos + 1);
}

struct URLEncodeLength {
  using RESULT_TYPE = idx_t;

  static void ProcessCharacter(idx_t& result, char) { result++; }

  static void ProcessHex(idx_t& result, const char*, idx_t) { result++; }
};

struct URLEncodeWrite {
  using RESULT_TYPE = char*;

  static void ProcessCharacter(char*& result, char c) {
    *result = c;
    result++;
  }

  static void ProcessHex(char*& result, const char* input, idx_t idx) {
    uint32_t hex_first = StringUtil::GetHexValue(input[idx + 1]);
    uint32_t hex_second = StringUtil::GetHexValue(input[idx + 2]);
    uint32_t hex_value = (hex_first << 4) + hex_second;
    ProcessCharacter(result, static_cast<char>(hex_value));
  }
};

template<typename OP>
void URLEncodeInternal(const char* input, idx_t input_size,
                       typename OP::RESULT_TYPE& result, bool encode_slash) {
  // https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-query-string-auth.html
  for (idx_t i = 0; i < input_size; i++) {
    char ch = input[i];
    if ((ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') ||
        (ch >= '0' && ch <= '9') || ch == '_' || ch == '-' || ch == '~' ||
        ch == '.') {
      OP::ProcessCharacter(result, ch);
    } else if (ch == '/' && !encode_slash) {
      OP::ProcessCharacter(result, ch);
    } else {
      const auto byte = static_cast<unsigned char>(ch);
      char digits[2];
      absl::BytesToHexStringInternal<true>(&byte, digits, 1);
      OP::ProcessCharacter(result, '%');
      OP::ProcessCharacter(result, digits[0]);
      OP::ProcessCharacter(result, digits[1]);
    }
  }
}

idx_t StringUtil::URLEncodeSize(const char* input, idx_t input_size,
                                bool encode_slash) {
  idx_t result_length = 0;
  URLEncodeInternal<URLEncodeLength>(input, input_size, result_length,
                                     encode_slash);
  return result_length;
}

void StringUtil::URLEncodeBuffer(const char* input, idx_t input_size,
                                 char* output, bool encode_slash) {
  URLEncodeInternal<URLEncodeWrite>(input, input_size, output, encode_slash);
}

std::string StringUtil::URLEncode(std::string_view input, bool encode_slash) {
  std::string result;
  result.resize_and_overwrite(
    URLEncodeSize(input.data(), input.size(), encode_slash),
    [&](char* data, size_t n) {
      URLEncodeBuffer(input.data(), input.size(), data, encode_slash);
      return n;
    });
  return result;
}

template<typename OP>
void URLDecodeInternal(const char* input, idx_t input_size,
                       typename OP::RESULT_TYPE& result, bool plus_to_space) {
  for (idx_t i = 0; i < input_size; i++) {
    char ch = input[i];
    if (plus_to_space && ch == '+') {
      OP::ProcessCharacter(result, ' ');
    } else if (ch == '%' && i + 2 < input_size &&
               absl::ascii_isxdigit(input[i + 1]) &&
               absl::ascii_isxdigit(input[i + 2])) {
      OP::ProcessHex(result, input, i);
      i += 2;
    } else {
      OP::ProcessCharacter(result, ch);
    }
  }
}

idx_t StringUtil::URLDecodeSize(const char* input, idx_t input_size,
                                bool plus_to_space) {
  idx_t result_length = 0;
  URLDecodeInternal<URLEncodeLength>(input, input_size, result_length,
                                     plus_to_space);
  return result_length;
}

void StringUtil::URLDecodeBuffer(const char* input, idx_t input_size,
                                 char* output, bool plus_to_space) {
  char* output_start = output;
  URLDecodeInternal<URLEncodeWrite>(input, input_size, output, plus_to_space);
  if (!irs::utf8_utils::IsValid(output_start,
                                NumericCast<idx_t>(output - output_start))) {
    throw InvalidInputException(
      "Failed to decode string \"%s\" using URL decoding - decoded value is "
      "invalid UTF8",
      std::string_view(input, input_size));
  }
}

void StringUtil::SkipBOM(const char* buffer_ptr, const idx_t& buffer_size,
                         idx_t& buffer_pos) {
  if (buffer_pos == 0 &&
      StartsWithBOM(std::string_view(buffer_ptr, buffer_size))) {
    buffer_pos = 3;
  }
}

std::string StringUtil::URLDecode(std::string_view input, bool plus_to_space) {
  std::string result;
  result.resize_and_overwrite(
    URLDecodeSize(input.data(), input.size(), plus_to_space),
    [](char*, size_t n) { return n; });
  URLDecodeBuffer(input.data(), input.size(), result.data(), plus_to_space);
  return result;
}

}  // namespace duckdb
