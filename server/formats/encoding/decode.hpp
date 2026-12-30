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

#include <cstdint>
#include <optional>
#include <string_view>

#include "iresearch/utils/constants.hpp"

namespace duckdb {

enum class TextEncoding : uint8_t {
  LATIN1,
  UTF16_LE,
  UTF16_BE,
  UTF32_LE,
  UTF32_BE,
};

struct NamedEncoding {
  std::string_view name;
  //! None for UTF-8, which the others are converted from and to
  std::optional<TextEncoding> encoding;
};

inline constexpr NamedEncoding kNamedEncodings[] = {
  {"utf-8", std::nullopt},
  {"latin-1", TextEncoding::LATIN1},
  {"utf-16", TextEncoding::UTF16_LE},
  {"utf-16le", TextEncoding::UTF16_LE},
  {"utf-16be", TextEncoding::UTF16_BE},
  {"utf-32", TextEncoding::UTF32_LE},
  {"utf-32le", TextEncoding::UTF32_LE},
  {"utf-32be", TextEncoding::UTF32_BE},
};

const NamedEncoding* FindNamedEncoding(std::string_view name);

enum class Utf8DecodeStatus : uint8_t {
  DONE,
  INCOMPLETE,
  FULL,
  INVALID,
};

struct Utf8DecodeResult {
  idx_t read;
  idx_t written;
  Utf8DecodeStatus status;
};

Utf8DecodeResult DecodeToUtf8(TextEncoding encoding, const char* input,
                              idx_t size, char* output, idx_t capacity);

}  // namespace duckdb
