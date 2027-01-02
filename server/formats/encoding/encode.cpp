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

#include "server/formats/encoding/encode.hpp"

#include <bit>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "server/formats/copy/options.hpp"
#include "server/formats/csv/fields.hpp"
#include "simdutf.h"

namespace duckdb {
namespace {

[[noreturn]] void ThrowInvalidUtf8(std::string_view utf8) {
  ThrowCopyError(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE, CopyInvalidUtf8(utf8));
}

[[noreturn]] void ThrowNotLatin1(std::string_view utf8) {
  const idx_t valid =
    irs::utf8_utils::ValidPrefixLength(utf8.data(), utf8.size());
  for (idx_t at = 0; at < valid;) {
    const auto lead = static_cast<uint8_t>(utf8[at]);
    const idx_t length = irs::utf8_utils::ClassifyLead(lead).claimed;
    if (length > 2 || (length == 2 && lead > 0xC3)) {
      ThrowNotInLatin1(utf8.substr(at));
    }
    at += length;
  }
  ThrowInvalidUtf8(utf8);
}

}  // namespace

void ThrowNotInLatin1(std::string_view utf8) {
  const auto length =
    irs::utf8_utils::ClassifyLead(static_cast<uint8_t>(utf8.front())).claimed;
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_UNTRANSLATABLE_CHARACTER),
    ERR_MSG("character with byte sequence ",
            irs::utf8_utils::ByteSequence(utf8.substr(0, length)),
            " in encoding \"UTF8\" has no equivalent in encoding \"LATIN1\""));
}

std::optional<TextEncoding> CopyOutputEncoding(std::string_view name) {
  const auto* const found = FindNamedEncoding(name);
  if (!found) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("COPY has no encoder for \"", name, "\""));
  }
  return found->encoding;
}

void CopyEncoder::Encode(std::string_view input, irs::TrackedString& out) {
  if (!carry.empty()) {
    const idx_t length =
      irs::utf8_utils::ClassifyLead(static_cast<uint8_t>(carry[0])).claimed;
    const idx_t take = std::min<idx_t>(length - carry.size(), input.size());
    carry.append(input.data(), take);
    input.remove_prefix(take);
    if (carry.size() < length) {
      return;
    }
    EncodeComplete(carry, out);
    carry.clear();
  }
  const idx_t end = simdutf::trim_partial_utf8(input.data(), input.size());
  const auto data = input.substr(0, end);
  carry.assign(input.substr(end));
  if (!data.empty()) {
    EncodeComplete(data, out);
  }
}

void CopyEncoder::EncodeComplete(std::string_view data,
                                 irs::TrackedString& out) const {
  const idx_t old = out.size();
  switch (encoding) {
    case TextEncoding::LATIN1: {
      size_t written;
      out.resize_and_overwrite(old + data.size(), [&](char* buffer, size_t) {
        written = simdutf::convert_utf8_to_latin1(data.data(), data.size(),
                                                  buffer + old);
        return old + written;
      });
      if (written == 0) {
        ThrowNotLatin1(data);
      }
      return;
    }
    case TextEncoding::UTF16_LE:
    case TextEncoding::UTF16_BE: {
      size_t written;
      const auto bound =
        simdutf::utf16_length_from_utf8(data.data(), data.size());
      out.resize_and_overwrite(old + bound * sizeof(char16_t), [&](char* buffer,
                                                                   size_t) {
        const auto units = reinterpret_cast<char16_t*>(buffer + old);
        written =
          encoding == TextEncoding::UTF16_BE
            ? simdutf::convert_utf8_to_utf16be(data.data(), data.size(), units)
            : simdutf::convert_utf8_to_utf16le(data.data(), data.size(), units);
        return old + written * sizeof(char16_t);
      });
      if (written == 0) {
        ThrowInvalidUtf8(data);
      }
      return;
    }
    case TextEncoding::UTF32_LE:
    case TextEncoding::UTF32_BE: {
      size_t written;
      const auto bound =
        simdutf::utf32_length_from_utf8(data.data(), data.size());
      out.resize_and_overwrite(
        old + bound * sizeof(char32_t), [&](char* buffer, size_t) {
          const auto units = reinterpret_cast<char32_t*>(buffer + old);
          written =
            simdutf::convert_utf8_to_utf32(data.data(), data.size(), units);
          if (encoding == TextEncoding::UTF32_BE) {
            for (idx_t i = 0; i < written; i++) {
              units[i] = std::byteswap(units[i]);
            }
          }
          return old + written * sizeof(char32_t);
        });
      if (written == 0) {
        ThrowInvalidUtf8(data);
      }
      return;
    }
  }
}

}  // namespace duckdb
