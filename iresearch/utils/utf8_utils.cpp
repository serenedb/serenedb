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

#include "iresearch/utils/utf8_utils.hpp"

#include <algorithm>

#include "iresearch/common/exception.hpp"

namespace irs::utf8_utils {
namespace {

void AssignInvalidReason(UnicodeInvalidReason* invalid_reason,
                         size_t* invalid_pos, size_t pos,
                         UnicodeInvalidReason reason) {
  if (invalid_reason) {
    *invalid_reason = reason;
  }
  if (invalid_pos) {
    *invalid_pos = pos;
  }
}

template<int ExtraBytes, int Mask>
UnicodeType ExtraByteLoop(size_t first_pos, int utf8char, size_t& i,
                          const char* s, size_t len,
                          UnicodeInvalidReason* invalid_reason,
                          size_t* invalid_pos) {
  if (len - i < ExtraBytes + 1) {
    AssignInvalidReason(invalid_reason, invalid_pos, first_pos,
                        UnicodeInvalidReason::ByteMismatch);
    return UnicodeType::Invalid;
  }
  for (int j = 0; j < ExtraBytes; j++) {
    const auto c = static_cast<uint8_t>(s[++i]);
    if (!IsContinuation(c)) {
      AssignInvalidReason(invalid_reason, invalid_pos, i,
                          UnicodeInvalidReason::ByteMismatch);
      return UnicodeType::Invalid;
    }
    utf8char = (utf8char << 6) | (c & 0x3F);
  }
  if ((utf8char & Mask) == 0 || utf8char > static_cast<int>(kMaxChar32) ||
      (utf8char & 0x1FFF800) == 0xD800) {
    AssignInvalidReason(invalid_reason, invalid_pos, first_pos,
                        UnicodeInvalidReason::InvalidUnicode);
    return UnicodeType::Invalid;
  }
  return UnicodeType::Utf8;
}

UnicodeType AnalyzeScalar(const char* s, size_t len, size_t i,
                          UnicodeInvalidReason* invalid_reason,
                          size_t* invalid_pos) {
  auto type = UnicodeType::Ascii;
  constexpr uint64_t kMask = 0x8080808080808080ULL;
  while (i < len) {
    for (; i + sizeof(uint64_t) <= len; i += sizeof(uint64_t)) {
      uint64_t word;
      std::memcpy(&word, s + i, sizeof(word));
      if (word & kMask) {
        break;
      }
    }
    const auto end = std::min(i + sizeof(uint64_t), len);
    for (; i < end; i++) {
      const auto lead = static_cast<uint8_t>(s[i]);
      if ((lead & 0x80) == 0) {
        continue;
      }
      const size_t first_pos = i;
      switch (IsLead(lead) ? ClassifyLead(lead).claimed : 0) {
        case 2:
          type = ExtraByteLoop<1, 0x000780>(first_pos, lead & 0x1F, i, s, len,
                                            invalid_reason, invalid_pos);
          break;
        case 3:
          type = ExtraByteLoop<2, 0x00F800>(first_pos, lead & 0x0F, i, s, len,
                                            invalid_reason, invalid_pos);
          break;
        case 4:
          type = ExtraByteLoop<3, 0x1F0000>(first_pos, lead & 0x07, i, s, len,
                                            invalid_reason, invalid_pos);
          break;
        default:
          AssignInvalidReason(invalid_reason, invalid_pos, i,
                              UnicodeInvalidReason::ByteMismatch);
          return UnicodeType::Invalid;
      }
      if (type == UnicodeType::Invalid) {
        return type;
      }
    }
  }
  return type;
}

}  // namespace

UnicodeType Analyze(const char* s, size_t len,
                    UnicodeInvalidReason* invalid_reason, size_t* invalid_pos) {
  const size_t i = AsciiPrefix(s, len);
  if (i == len) {
    return UnicodeType::Ascii;
  }
  if (simdutf::validate_utf8(s + i, len - i)) {
    return UnicodeType::Utf8;
  }
  return AnalyzeScalar(s, len, i, invalid_reason, invalid_pos);
}

size_t MakeValid(char* s, size_t len, char special_flag) {
  size_t out = 0;
  ForEachValidRun(
    s, len,
    [&](const char* run, size_t length) {
      std::memmove(s + out, run, length);
      out += length;
    },
    [&] { s[out++] = special_flag; });
  return out;
}

std::string RemoveInvalid(const char* s, size_t len) {
  std::string result;
  result.reserve(len);
  ForEachValidRun(
    s, len, [&](const char* run, size_t length) { result.append(run, length); },
    [] {});
  return result;
}

bool CodepointToUtf8(int cp, int& sz, char* c) noexcept {
  if (cp < 0 || cp > static_cast<int>(kMaxChar32) ||
      (cp >= 0xD800 && cp <= 0xDFFF)) {
    sz = -1;
    return false;
  }
  sz = static_cast<int>(FromChar32(static_cast<uint32_t>(cp), c));
  return true;
}

int CodepointLength(int cp) {
  if (cp >= 0xD800 && cp <= 0xDFFF) {
    throw duckdb::InternalException(
      "invalid code point detected in CodepointLength (0xd800 to 0xdfff), "
      "likely due to invalid UTF-8");
  }
  if (cp < 0 || cp > static_cast<int>(kMaxChar32)) {
    throw duckdb::InternalException(
      "invalid code point detected in CodepointLength, likely due to invalid "
      "UTF-8");
  }
  return static_cast<int>(LengthFromChar32(static_cast<uint32_t>(cp)));
}

int32_t Utf8ToCodepoint(const char* c, int& sz, size_t length) {
  const auto* u = reinterpret_cast<const uint8_t*>(c);
  const uint8_t u0 = u[0];
  if (u0 < 0x80) {
    sz = 1;
    return u0;
  }
  size_t needed;
  if (u0 >= 0xF0 && u0 <= 0xF7) {
    needed = 4;
  } else if (u0 >= 0xE0) {
    needed = u0 <= 0xEF ? 3 : 0;
  } else if (u0 >= 0xC0) {
    needed = 2;
  } else {
    needed = 0;
  }
  if (needed == 0) {
    throw duckdb::InvalidInputException(
      "invalid lead byte detected in Utf8ToCodepoint, likely due to invalid "
      "UTF-8");
  }
  if (length < needed) {
    throw duckdb::InvalidInputException(
      "truncated UTF-8 sequence detected in Utf8ToCodepoint");
  }
  if (needed == 3 && u0 == 0xED && (u[1] & 0xA0) == 0xA0) {
    throw duckdb::InvalidInputException(
      "invalid code point detected in Utf8ToCodepoint (0xd800 to 0xdfff), "
      "likely due to invalid UTF-8");
  }
  const auto* it = u;
  sz = static_cast<int>(needed);
  return static_cast<int32_t>(ToChar32(it));
}

bool FindNextLegalUtf8(std::string& str) {
  while (!str.empty()) {
    size_t last_start = str.size();
    while (last_start > 0 && IsContinuation(str[last_start - 1])) {
      last_start--;
    }
    if (last_start == 0) {
      throw duckdb::InvalidInputException("Invalid UTF8 found in string \"%s\"",
                                          str);
    }
    last_start--;
    const auto* seq =
      reinterpret_cast<const uint8_t*>(str.c_str() + last_start);
    int32_t codepoint;
    if (seq[0] == 0xED && (seq[1] & 0xE0) == 0xA0) {
      codepoint = 0xE000;
    } else {
      int size;
      codepoint = Utf8ToCodepoint(str.c_str() + last_start, size,
                                  str.size() - last_start) +
                  1;
      if (codepoint >= 0xD800 && codepoint <= 0xDFFF) {
        codepoint = 0xE000;
      }
    }
    str.resize(last_start);
    if (codepoint <= static_cast<int32_t>(kMaxChar32)) {
      char encoded[kMaxCharSize];
      str.append(encoded,
                 FromChar32(static_cast<uint32_t>(codepoint), encoded));
      return true;
    }
  }
  return false;
}

bool ValidUpperBound(std::string_view str, std::string& result) {
  if (str.empty()) {
    return false;
  }
  const auto* data = reinterpret_cast<const uint8_t*>(str.data());
  size_t start = str.size() - 1;
  while (start > 0 && IsContinuation(data[start])) {
    start--;
  }
  const uint8_t lead = data[start];
  if (!IsLead(lead)) {
    result.assign(str.data(), start);
    return FindNextLegalUtf8(result);
  }
  const size_t total = ClassifyLead(lead).claimed;
  result.assign(str);
  for (size_t present = str.size() - start; present < total; present++) {
    result += '\xBF';
  }
  return FindNextLegalUtf8(result);
}

bool ValidLowerBound(std::string_view str, std::string& result) {
  size_t invalid_pos;
  if (Analyze(str.data(), str.size(), nullptr, &invalid_pos) !=
      UnicodeType::Invalid) {
    result = str;
    return true;
  }
  result = str.substr(0, invalid_pos + 1);
  result[invalid_pos] = '\0';
  return true;
}

}  // namespace irs::utf8_utils
