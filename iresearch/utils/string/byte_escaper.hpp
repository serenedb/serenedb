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

#include <bit>
#include <cstring>
#include <string>
#include <string_view>

#include "iresearch/utils/bits/byte_set.hpp"
#include "iresearch/utils/bits/csv_simd.hpp"
#include "iresearch/utils/bits/read_within_page.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

class ByteSet {
 public:
  constexpr ByteSet() = default;
  constexpr explicit ByteSet(std::string_view bytes) {
    irs::ByteSet next;
    for (const char byte : bytes) {
      next.Add(static_cast<uint8_t>(byte));
    }
    Take(next);
  }

  constexpr void Add(char byte) { AddRange(byte, byte); }
  constexpr void AddRange(char first, char last) {
    auto next = members;
    next.AddRange(static_cast<uint8_t>(first), static_cast<uint8_t>(last));
    Take(next);
  }

  uint64_t operator()(const CsvVector& block) const {
    return block.Classify(classifier);
  }
  bool In(std::string_view field) const {
    if (field.size() - 1 < CSV_BLOCK_BYTES - 1) {
      if (const char* readable =
            ReadableWithinPage(field.data(), CSV_BLOCK_BYTES)) {
        return (CsvVector(readable).Classify(classifier) &
                ((uint64_t(1) << field.size()) - 1)) != 0;
      }
    }
    return Find(field, 0) < field.size();
  }
  inline idx_t Find(std::string_view field, idx_t from) const;

 private:
  constexpr void Take(const irs::ByteSet& next) {
    const auto fitting = irs::ByteClassifier::Of(next);
    if (!fitting) [[unlikely]] {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("ByteSet holds at most eight different low-nibble patterns"));
    }
    members = next;
    classifier = *fitting;
  }

  irs::ByteSet members;
  irs::ByteClassifier classifier;
};

class EntityEscaper {
 public:
  explicit EntityEscaper(std::string_view bytes,
                         std::string_view apostrophe = "&#x27;");

  static const EntityEscaper& Xml();

  idx_t EscapedSize(std::string_view text) const;
  char* Write(char* out, std::string_view text) const;
  std::string Escaped(std::string_view text) const;

 private:
  struct Entity {
    char text[7];
    uint8_t size;
  };

  const Entity& EntityOf(char byte) const { return entities[byte & 0x0F]; }

  ByteSet specials;
  Entity entities[16] = {};
};

template<typename... BYTES>
auto MatchAny(BYTES... bytes) {
  return [=](const CsvVector& block) { return block.EqualAny(bytes...); };
}

template<typename MATCH>
uint64_t SpecialBits(std::string_view field, idx_t at, const MATCH& match) {
  const idx_t rest = field.size() - at;
  return match(LoadBlock(field.data() + at, rest)) & irs::LowBits(rest);
}

template<typename MATCH>
idx_t FindSpecial(std::string_view field, idx_t from, const MATCH& match) {
  for (idx_t block = from; block < field.size(); block += CSV_BLOCK_BYTES) {
    if (const uint64_t bits = SpecialBits(field, block, match)) {
      return block + static_cast<idx_t>(std::countr_zero(bits));
    }
  }
  return field.size();
}

inline idx_t ByteSet::Find(std::string_view field, idx_t from) const {
  return FindSpecial(field, from, *this);
}

template<typename MATCH, typename VISIT>
void ForEachSpecial(std::string_view field, const MATCH& match, VISIT&& visit) {
  idx_t next = 0;
  for (idx_t block = 0; block < field.size(); block += CSV_BLOCK_BYTES) {
    if (next >= block + CSV_BLOCK_BYTES) {
      continue;
    }
    for (uint64_t bits = SpecialBits(field, block, match); bits;
         bits &= bits - 1) {
      const idx_t at = block + static_cast<idx_t>(std::countr_zero(bits));
      if (at >= next) {
        next = visit(at);
      }
    }
  }
}

template<typename MATCH>
idx_t CountSpecials(std::string_view field, const MATCH& match) {
  idx_t count = 0;
  for (idx_t block = 0; block < field.size(); block += CSV_BLOCK_BYTES) {
    count +=
      static_cast<idx_t>(std::popcount(SpecialBits(field, block, match)));
  }
  return count;
}

template<typename MATCH, typename EXTRA>
idx_t EscapedSize(std::string_view field, const MATCH& match, EXTRA&& extra) {
  idx_t size = field.size();
  ForEachSpecial(field, match, [&](idx_t at) {
    size += static_cast<idx_t>(extra(field[at]));
    return at + 1;
  });
  return size;
}

template<typename MATCH, typename REWRITE>
char* RewriteSpecials(char* out, std::string_view field, const MATCH& match,
                      REWRITE&& rewrite) {
  idx_t from = 0;
  ForEachSpecial(field, match, [&](idx_t at) {
    if (at != from) {
      memcpy(out, field.data() + from, at - from);
      out += at - from;
    }
    from = rewrite(out, at);
    return from;
  });
  memcpy(out, field.data() + from, field.size() - from);
  return out + (field.size() - from);
}

template<typename MATCH, typename SUBSTITUTE>
char* WriteEscaped(char* out, std::string_view field, const MATCH& match,
                   SUBSTITUTE&& substitute) {
  return RewriteSpecials(out, field, match, [&](char*& cursor, idx_t at) {
    cursor = substitute(cursor, field[at]);
    return at + 1;
  });
}

template<typename MATCH>
char* WritePrefixed(char* out, std::string_view field, const MATCH& match,
                    char prefix) {
  return WriteEscaped(out, field, match, [prefix](char* cursor, char byte) {
    cursor[0] = prefix;
    cursor[1] = byte;
    return cursor + 2;
  });
}

template<typename MATCH>
void PrefixInPlace(char* data, idx_t size, idx_t specials, idx_t lead,
                   const MATCH& match, char prefix) {
  const std::string_view field(data, size);
  idx_t end = size;
  idx_t shift = specials + lead;
  for (idx_t block = size ? (size - 1) / CSV_BLOCK_BYTES * CSV_BLOCK_BYTES : 0;
       shift > lead; block -= CSV_BLOCK_BYTES) {
    for (uint64_t bits = SpecialBits(field, block, match); bits;) {
      const auto bit = static_cast<idx_t>(63 - std::countl_zero(bits));
      const idx_t at = block + bit;
      memmove(data + at + shift, data + at, end - at);
      data[at + --shift] = prefix;
      end = at;
      bits &= ~(uint64_t(1) << bit);
    }
  }
  if (lead) {
    memmove(data + lead, data, end);
  }
}

}  // namespace duckdb
