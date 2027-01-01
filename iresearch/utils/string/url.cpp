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

#include "iresearch/utils/string/url.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/escaping.h>
#include <absl/strings/internal/escaping.h>
#include <absl/strings/str_cat.h>

#include <cstring>

namespace irs::url {
namespace {

char* Copy(std::string_view text, char* out) noexcept {
  std::memcpy(out, text.data(), text.size());
  return out + text.size();
}

}  // namespace

size_t EncodedSize(std::string_view text, const absl::CharSet& plain) noexcept {
  size_t size = text.size();
  for (const char c : text) {
    size += plain.contains(c) ? 0 : 2;
  }
  return size;
}

char* Encode(std::string_view text, const absl::CharSet& plain,
             char* out) noexcept {
  for (const char c : text) {
    if (plain.contains(c)) {
      *out++ = c;
      continue;
    }
    *out++ = '%';
    const auto byte = static_cast<unsigned char>(c);
    absl::BytesToHexStringInternal<true>(&byte, out, 1);
    out += 2;
  }
  return out;
}

void AppendEncoded(std::string& out, std::string_view text,
                   const absl::CharSet& plain) {
  const auto offset = out.size();
  out.resize_and_overwrite(offset + EncodedSize(text, plain),
                           [&](char* data, size_t size) {
                             Encode(text, plain, data + offset);
                             return size;
                           });
}

void AppendParameter(std::string& out, std::string_view name,
                     std::string_view value) {
  absl::StrAppend(&out, out.empty() ? "" : "&", name, "=");
  AppendEncoded(out, value);
}

char* Decode(std::string_view text, bool plus_is_space, char* out) noexcept {
  while (!text.empty()) {
    if (text.front() != '%') {
      const auto plain = text.substr(0, text.find('%'));
      auto* end = Copy(plain, out);
      if (plus_is_space) {
        std::replace(out, end, '+', ' ');
      }
      out = end;
      text.remove_prefix(plain.size());
    } else if (text.size() > 2 && absl::IsHexDigit(text[1]) &&
               absl::IsHexDigit(text[2])) {
      *out++ = static_cast<char>(absl::HexDigitValue(text[1]) << 4 |
                                 absl::HexDigitValue(text[2]));
      text.remove_prefix(3);
    } else {
      *out++ = '%';
      text.remove_prefix(1);
    }
  }
  return out;
}

std::string_view AppendDecoded(std::string& out, std::string_view text,
                               bool plus_is_space) {
  const auto offset = out.size();
  out.resize_and_overwrite(offset + text.size(), [&](char* data, size_t) {
    return Decode(text, plus_is_space, data + offset) - data;
  });
  return std::string_view{out}.substr(offset);
}

std::string Decoded(std::string_view text) {
  std::string result;
  AppendDecoded(result, text, false);
  return result;
}

}  // namespace irs::url
