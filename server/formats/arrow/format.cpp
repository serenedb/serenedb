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
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>

#include <array>

namespace duckdb {
namespace {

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

std::optional<ArrowFormat> ParseSized(ArrowFormatKind kind,
                                      std::string_view size) {
  ArrowFormat format{.kind = kind};
  if (!ParseNumber(size, format.size)) {
    return std::nullopt;
  }
  return format;
}

std::optional<ArrowFormat> ParseUnion(ArrowFormatKind kind,
                                      std::string_view ids) {
  ArrowFormat format{.kind = kind};
  for (const auto id : absl::StrSplit(ids, ',', absl::SkipEmpty())) {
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

std::optional<ArrowFormat> ParseNested(std::string_view text) {
  using enum ArrowFormatKind;
  if (text.size() == 1) {
    switch (text[0]) {
      case 'l':
        return ArrowFormat{.kind = List};
      case 'L':
        return ArrowFormat{.kind = LargeList};
      case 's':
        return ArrowFormat{.kind = Struct};
      case 'm':
        return ArrowFormat{.kind = Map};
      case 'r':
        return ArrowFormat{.kind = RunEnd};
      default:
        return std::nullopt;
    }
  }
  if (text == "vl") {
    return ArrowFormat{.kind = ListView};
  }
  if (text == "vL") {
    return ArrowFormat{.kind = LargeListView};
  }
  if (absl::ConsumePrefix(&text, "w:")) {
    return ParseSized(FixedList, text);
  }
  if (absl::ConsumePrefix(&text, "us:")) {
    return ParseUnion(SparseUnion, text);
  }
  if (absl::ConsumePrefix(&text, "ud:")) {
    return ParseUnion(DenseUnion, text);
  }
  return std::nullopt;
}

}  // namespace

std::optional<ArrowFormat> ArrowFormat::Parse(std::string_view text) {
  using enum ArrowFormatKind;
  if (text.size() == 1) {
    switch (text[0]) {
      case 'n':
        return ArrowFormat{.kind = Null};
      case 'b':
        return ArrowFormat{.kind = Bool};
      case 'c':
        return ArrowFormat{.kind = Int8};
      case 'C':
        return ArrowFormat{.kind = UInt8};
      case 's':
        return ArrowFormat{.kind = Int16};
      case 'S':
        return ArrowFormat{.kind = UInt16};
      case 'i':
        return ArrowFormat{.kind = Int32};
      case 'I':
        return ArrowFormat{.kind = UInt32};
      case 'l':
        return ArrowFormat{.kind = Int64};
      case 'L':
        return ArrowFormat{.kind = UInt64};
      case 'e':
        return ArrowFormat{.kind = Half};
      case 'f':
        return ArrowFormat{.kind = Float};
      case 'g':
        return ArrowFormat{.kind = Double};
      case 'z':
        return ArrowFormat{.kind = Binary};
      case 'Z':
        return ArrowFormat{.kind = LargeBinary};
      case 'u':
        return ArrowFormat{.kind = Utf8};
      case 'U':
        return ArrowFormat{.kind = LargeUtf8};
      default:
        return std::nullopt;
    }
  }
  if (text == "vz") {
    return ArrowFormat{.kind = BinaryView};
  }
  if (text == "vu") {
    return ArrowFormat{.kind = Utf8View};
  }
  if (text.starts_with('t')) {
    return ParseTemporal(text);
  }
  if (absl::ConsumePrefix(&text, "+")) {
    return ParseNested(text);
  }
  if (absl::ConsumePrefix(&text, "d:")) {
    return ParseDecimal(text);
  }
  if (absl::ConsumePrefix(&text, "w:")) {
    return ParseSized(FixedBinary, text);
  }
  return std::nullopt;
}

}  // namespace duckdb
