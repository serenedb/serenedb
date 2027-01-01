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

#include "server/formats/encoding/decode.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>

#include <bit>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "simdutf.h"

namespace duckdb {
namespace {

constexpr idx_t BLOCK_BYTES = 4096;

struct Latin1Decoder {
  using UNIT = char;
  static constexpr idx_t UTF8_PER_UNIT = 2;
  static constexpr bool SWAP = false;

  static bool StartsPair(const char*) { return false; }
  static idx_t Convert(const char* input, idx_t count, char* output) {
    return simdutf::convert_latin1_to_utf8(input, count, output);
  }
  static idx_t ValidUnits(const char*, idx_t count) { return count; }
};

template<std::endian ENDIAN>
struct Utf16Decoder {
  using UNIT = char16_t;
  static constexpr idx_t UTF8_PER_UNIT = 3;
  static constexpr bool SWAP = false;

  static bool StartsPair(const char* unit) {
    return (static_cast<uint8_t>(unit[ENDIAN == std::endian::big ? 0 : 1]) &
            0xFC) == 0xD8;
  }
  static idx_t Convert(const char16_t* input, idx_t count, char* output) {
    if constexpr (ENDIAN == std::endian::big) {
      return simdutf::convert_utf16be_to_utf8(input, count, output);
    } else {
      return simdutf::convert_utf16le_to_utf8(input, count, output);
    }
  }
  static idx_t ValidUnits(const char16_t* input, idx_t count) {
    if constexpr (ENDIAN == std::endian::big) {
      return simdutf::validate_utf16be_with_errors(input, count).count;
    } else {
      return simdutf::validate_utf16le_with_errors(input, count).count;
    }
  }
};

template<std::endian ENDIAN>
struct Utf32Decoder {
  using UNIT = char32_t;
  static constexpr idx_t UTF8_PER_UNIT = 4;
  static constexpr bool SWAP = ENDIAN != std::endian::native;

  static bool StartsPair(const char*) { return false; }
  static idx_t Convert(const char32_t* input, idx_t count, char* output) {
    return simdutf::convert_utf32_to_utf8(input, count, output);
  }
  static idx_t ValidUnits(const char32_t* input, idx_t count) {
    return simdutf::validate_utf32_with_errors(input, count).count;
  }
};

template<typename OP>
auto VisitDecoder(TextEncoding encoding, OP&& op) {
  switch (encoding) {
    case TextEncoding::LATIN1:
      return op.template operator()<Latin1Decoder>();
    case TextEncoding::UTF16_LE:
      return op.template operator()<Utf16Decoder<std::endian::little>>();
    case TextEncoding::UTF16_BE:
      return op.template operator()<Utf16Decoder<std::endian::big>>();
    case TextEncoding::UTF32_LE:
      return op.template operator()<Utf32Decoder<std::endian::little>>();
    case TextEncoding::UTF32_BE:
      return op.template operator()<Utf32Decoder<std::endian::big>>();
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Unsupported text encoding"));
}

template<typename DECODER>
const DECODER::UNIT* CopyUnits(const char* input, idx_t count,
                               typename DECODER::UNIT* units) {
  memcpy(units, input, count * sizeof(typename DECODER::UNIT));
  if constexpr (DECODER::SWAP) {
    for (idx_t i = 0; i < count; i++) {
      units[i] = std::byteswap(units[i]);
    }
  }
  return units;
}

template<typename DECODER>
Utf8DecodeResult DecodeUnits(const char* input, idx_t size, char* output,
                             idx_t capacity) {
  using UNIT = DECODER::UNIT;
  const idx_t units = size / sizeof(UNIT);
  const bool direct =
    !DECODER::SWAP && reinterpret_cast<uintptr_t>(input) % alignof(UNIT) == 0;
  UNIT block[BLOCK_BYTES / sizeof(UNIT)];
  idx_t read = 0;
  idx_t written = 0;
  while (true) {
    auto count = std::min<idx_t>(units - read,
                                 (capacity - written) / DECODER::UTF8_PER_UNIT);
    if (!direct) {
      count = std::min<idx_t>(count, BLOCK_BYTES / sizeof(UNIT));
    }
    if (count != 0 &&
        DECODER::StartsPair(input + (read + count - 1) * sizeof(UNIT))) {
      count--;
    }
    if (count == 0) {
      break;
    }
    const auto batch =
      direct ? reinterpret_cast<const UNIT*>(input) + read
             : CopyUnits<DECODER>(input + read * sizeof(UNIT), count, block);
    const auto converted = DECODER::Convert(batch, count, output + written);
    if (converted == 0) {
      const auto valid = DECODER::ValidUnits(batch, count);
      written += DECODER::Convert(batch, valid, output + written);
      return {(read + valid) * sizeof(UNIT), written,
              Utf8DecodeStatus::INVALID};
    }
    read += count;
    written += converted;
  }
  while (read < units) {
    const auto sequence = input + read * sizeof(UNIT);
    const idx_t length = DECODER::StartsPair(sequence) ? 2 : 1;
    if (read + length > units) {
      break;
    }
    if (written == capacity) {
      return {read * sizeof(UNIT), written, Utf8DecodeStatus::FULL};
    }
    UNIT copy[2];
    char utf8[4];
    const auto converted = DECODER::Convert(
      CopyUnits<DECODER>(sequence, length, copy), length, utf8);
    if (converted == 0) {
      return {read * sizeof(UNIT), written, Utf8DecodeStatus::INVALID};
    }
    if (converted > capacity - written) {
      return {read * sizeof(UNIT), written, Utf8DecodeStatus::FULL};
    }
    memcpy(output + written, utf8, converted);
    read += length;
    written += converted;
  }
  const auto status = read * sizeof(UNIT) == size
                        ? Utf8DecodeStatus::DONE
                        : Utf8DecodeStatus::INCOMPLETE;
  return {read * sizeof(UNIT), written, status};
}

}  // namespace

Utf8DecodeResult DecodeToUtf8(TextEncoding encoding, const char* input,
                              idx_t size, char* output, idx_t capacity) {
  return VisitDecoder(encoding, [&]<typename DECODER> {
    return DecodeUnits<DECODER>(input, size, output, capacity);
  });
}

const NamedEncoding* FindNamedEncoding(std::string_view name) {
  const auto* const found =
    absl::c_find_if(kNamedEncodings, [&](const NamedEncoding& each) {
      return absl::EqualsIgnoreCase(each.name, name);
    });
  return found == std::end(kNamedEncodings) ? nullptr : found;
}

}  // namespace duckdb
