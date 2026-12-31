////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "server/formats/arrow/format.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>

#include <array>
#include <utility>

#include "iresearch/utils/debug/d_assert.hpp"

namespace duckdb {
namespace {

constexpr std::pair<std::string_view, ArrowFormatKind> kPlainFormats[] = {
  {"n", ArrowFormatKind::Null},
  {"b", ArrowFormatKind::Bool},
  {"c", ArrowFormatKind::Int8},
  {"C", ArrowFormatKind::UInt8},
  {"s", ArrowFormatKind::Int16},
  {"S", ArrowFormatKind::UInt16},
  {"i", ArrowFormatKind::Int32},
  {"I", ArrowFormatKind::UInt32},
  {"l", ArrowFormatKind::Int64},
  {"L", ArrowFormatKind::UInt64},
  {"e", ArrowFormatKind::Half},
  {"f", ArrowFormatKind::Float},
  {"g", ArrowFormatKind::Double},
  {"z", ArrowFormatKind::Binary},
  {"Z", ArrowFormatKind::LargeBinary},
  {"vz", ArrowFormatKind::BinaryView},
  {"u", ArrowFormatKind::Utf8},
  {"U", ArrowFormatKind::LargeUtf8},
  {"vu", ArrowFormatKind::Utf8View},
  {"+l", ArrowFormatKind::List},
  {"+L", ArrowFormatKind::LargeList},
  {"+vl", ArrowFormatKind::ListView},
  {"+vL", ArrowFormatKind::LargeListView},
  {"+s", ArrowFormatKind::Struct},
  {"+m", ArrowFormatKind::Map},
  {"+r", ArrowFormatKind::RunEnd},
};

bool ParseNumber(std::string_view text, int32_t& value) {
  constexpr fast_float::parse_options kLenient{
    fast_float::chars_format::allow_leading_plus |
    fast_float::chars_format::skip_white_space};
  const auto* const end = text.data() + text.size();
  const auto parsed =
    fast_float::from_chars_advanced(text.data(), end, value, kLenient);
  return parsed.ec == std::errc{} && parsed.ptr == end && value >= 0;
}

std::optional<ArrowFormat> ParseDecimal(std::string_view text) {
  const std::vector<std::string_view> numbers = absl::StrSplit(text, ',');
  ArrowFormat format{.kind = ArrowFormatKind::Decimal, .bits = 128};
  if (numbers.size() < 2 || numbers.size() > 3 ||
      !ParseNumber(numbers[0], format.size) ||
      !ParseNumber(numbers[1], format.scale) ||
      (numbers.size() == 3 && !ParseNumber(numbers[2], format.bits)) ||
      !absl::c_linear_search(std::to_array({32, 64, 128, 256}), format.bits)) {
    return std::nullopt;
  }
  return format;
}

std::optional<ArrowFormat> ParseUnion(std::string_view text) {
  ArrowFormat format{.kind = text[0] == 'd' ? ArrowFormatKind::DenseUnion
                                            : ArrowFormatKind::SparseUnion};
  for (const auto id : absl::StrSplit(text.substr(2), ',', absl::SkipEmpty())) {
    int32_t value;
    if (!ParseNumber(id, value) || value > 127) {
      return std::nullopt;
    }
    format.type_ids.push_back(static_cast<int8_t>(value));
  }
  return format;
}

std::optional<ArrowFormat> ParseTemporal(std::string_view text) {
  const auto timed = [&](ArrowFormatKind kind,
                         std::string_view units) -> std::optional<ArrowFormat> {
    if (text.size() != 3 || !units.contains(text[2])) {
      return std::nullopt;
    }
    return ArrowFormat{.kind = kind, .unit = text[2]};
  };
  switch (text[1]) {
    case 'd':
      return timed(ArrowFormatKind::Date, "Dm");
    case 't':
      return timed(ArrowFormatKind::Time, "smun");
    case 'D':
      return timed(ArrowFormatKind::Duration, "smun");
    case 'i':
      return timed(ArrowFormatKind::Interval, "MDn");
    case 's': {
      const auto colon = text.find(':');
      const auto zone =
        colon == std::string_view::npos ? "" : text.substr(colon + 1);
      text = text.substr(0, colon);
      auto format = timed(ArrowFormatKind::Timestamp, "smun");
      if (format) {
        format->zone = zone;
      }
      return format;
    }
    default:
      return std::nullopt;
  }
}

}  // namespace

std::optional<ArrowFormat> ArrowFormat::Parse(std::string_view text) {
  for (const auto& [plain, kind] : kPlainFormats) {
    if (plain == text) {
      return ArrowFormat{.kind = kind};
    }
  }
  if (text.starts_with('t') && text.size() >= 3) {
    return ParseTemporal(text);
  }
  if (absl::ConsumePrefix(&text, "d:")) {
    return ParseDecimal(text);
  }
  if (text.starts_with("+us:") || text.starts_with("+ud:")) {
    return ParseUnion(text.substr(2));
  }
  ArrowFormat format{.kind = absl::ConsumePrefix(&text, "+")
                               ? ArrowFormatKind::FixedList
                               : ArrowFormatKind::FixedBinary};
  if (!absl::ConsumePrefix(&text, "w:") || !ParseNumber(text, format.size)) {
    return std::nullopt;
  }
  return format;
}

std::string_view TextOf(ArrowFormatKind kind) {
  const auto* const it = absl::c_find_if(
    kPlainFormats, [&](const auto& plain) { return plain.second == kind; });
  D_ASSERT(it != std::end(kPlainFormats));
  return it->first;
}

}  // namespace duckdb
