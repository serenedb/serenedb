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

#pragma once

#include <absl/strings/ascii.h>

#include <cstddef>
#include <cstdint>

#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/string/html_entities.hpp"

namespace irs {

struct HtmlCharRef {
  static constexpr size_t kMaxName = 32;
  static constexpr size_t kMinLegacyName = 2;
  static constexpr uint16_t kWindows1252[32] = {
    0x20AC, 0x0081, 0x201A, 0x0192, 0x201E, 0x2026, 0x2020, 0x2021,
    0x02C6, 0x2030, 0x0160, 0x2039, 0x0152, 0x008D, 0x017D, 0x008F,
    0x0090, 0x2018, 0x2019, 0x201C, 0x201D, 0x2022, 0x2013, 0x2014,
    0x02DC, 0x2122, 0x0161, 0x203A, 0x0153, 0x009D, 0x017E, 0x0178};

  const char* end = nullptr;
  uint32_t cp[2] = {0, 0};
};

inline HtmlCharRef ParseHtmlNumericRef(const char* p,
                                       const char* end) noexcept {
  const bool hex = p != end && (*p == 'x' || *p == 'X');
  p += hex;
  const char* const digits = p;
  const uint32_t radix = hex ? 16 : 10;
  uint32_t cp = 0;
  for (; p != end; ++p) {
    uint32_t digit;
    if (*p >= '0' && *p <= '9') {
      digit = static_cast<uint32_t>(*p - '0');
    } else if (hex && absl::ascii_isxdigit(static_cast<unsigned char>(*p))) {
      digit = static_cast<uint32_t>((*p | 0x20) - 'a' + 10);
    } else {
      break;
    }
    if (cp <= utf8_utils::kMaxChar32) {
      cp = cp * radix + digit;
    }
  }
  if (p == digits) {
    return {};
  }
  if (cp == 0 || cp > utf8_utils::kMaxChar32 ||
      (cp >= 0xD800 && cp <= 0xDFFF)) {
    cp = utf8_utils::kReplacementChar32;
  } else if (cp >= 0x80 && cp <= 0x9F) {
    cp = HtmlCharRef::kWindows1252[cp - 0x80];
  }
  return {p != end && *p == ';' ? p + 1 : p, {cp, 0}};
}

inline HtmlCharRef ParseHtmlNamedRef(const char* p, const char* end) noexcept {
  const char* const name = p;
  while (p != end && static_cast<size_t>(p - name) < HtmlCharRef::kMaxName &&
         absl::ascii_isalnum(static_cast<unsigned char>(*p))) {
    ++p;
  }
  auto size = static_cast<size_t>(p - name);
  if (p != end && *p == ';') {
    if (const auto* entity = inet_html_entity_lookup(name, size + 1)) {
      return {p + 1, {entity->codepoints[0], entity->codepoints[1]}};
    }
  }
  for (; size >= HtmlCharRef::kMinLegacyName; --size) {
    if (const auto* entity = inet_html_entity_lookup(name, size)) {
      return {name + size, {entity->codepoints[0], entity->codepoints[1]}};
    }
  }
  return {};
}

inline HtmlCharRef ParseHtmlCharRef(const char* amp, const char* end) noexcept {
  const char* p = amp + 1;
  return p != end && *p == '#' ? ParseHtmlNumericRef(p + 1, end)
                               : ParseHtmlNamedRef(p, end);
}

}  // namespace irs
