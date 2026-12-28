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

#include "iresearch/utils/string/byte_escaper.hpp"

#include "iresearch/utils/error/exception.hpp"

namespace duckdb {

ByteSet::ByteSet(std::string_view bytes) {
  for (const char byte : bytes) {
    Add(byte);
  }
}

void ByteSet::Add(char byte) { AddRange(byte, byte); }

void ByteSet::AddRange(char first, char last) {
  Members next = members;
  for (unsigned value = static_cast<uint8_t>(first);
       value <= static_cast<uint8_t>(last); value++) {
    next[value >> 4] =
      static_cast<uint16_t>(next[value >> 4] | (1U << (value & 0x0F)));
  }
  Build(next);
  members = next;
}

void ByteSet::Build(const Members& next) {
  uint16_t groups[8];
  idx_t count = 0;
  uint8_t next_low[16] = {};
  uint8_t next_high[16] = {};
  for (idx_t nibble = 0; nibble < 16; nibble++) {
    const uint16_t lows = next[nibble];
    if (!lows) {
      continue;
    }
    idx_t group = 0;
    while (group < count && groups[group] != lows) {
      group++;
    }
    if (group == count) {
      if (count == 8) {
        throw InternalException(
          "ByteSet holds at most eight different low-nibble patterns");
      }
      groups[count++] = lows;
      for (idx_t value = 0; value < 16; value++) {
        if ((lows >> value) & 1) {
          next_low[value] =
            static_cast<uint8_t>(next_low[value] | (1U << group));
        }
      }
    }
    next_high[nibble] = static_cast<uint8_t>(1U << group);
  }
  memcpy(low, next_low, sizeof(low));
  memcpy(high, next_high, sizeof(high));
}

idx_t ByteSet::Find(std::string_view field, idx_t from) const {
  return FindSpecial(field, from, *this);
}

static std::string_view EntityText(char byte, std::string_view apostrophe) {
  switch (byte) {
    case '&':
      return "&amp;";
    case '<':
      return "&lt;";
    case '>':
      return "&gt;";
    case '"':
      return "&quot;";
    case '\'':
      return apostrophe;
    case '\r':
      return "&#x0d;";
    default:
      throw InternalException("No entity is known for the byte %d",
                              static_cast<uint8_t>(byte));
  }
}

EntityEscaper::EntityEscaper(std::string_view bytes,
                             std::string_view apostrophe)
  : specials(bytes) {
  for (const char byte : bytes) {
    const auto text = EntityText(byte, apostrophe);
    auto& entity = entities[byte & 0x0F];
    memcpy(entity.text, text.data(), text.size());
    entity.size = static_cast<uint8_t>(text.size());
  }
}

const EntityEscaper& EntityEscaper::Xml() {
  static const EntityEscaper escaper("&<>\r");
  return escaper;
}

idx_t EntityEscaper::EscapedSize(std::string_view text) const {
  return duckdb::EscapedSize(
    text, specials, [&](char byte) { return EntityOf(byte).size - 1; });
}

char* EntityEscaper::Write(char* out, std::string_view text) const {
  return WriteEscaped(out, text, specials, [&](char* cursor, char byte) {
    const auto& entity = EntityOf(byte);
    memcpy(cursor, entity.text, 4);
    memcpy(cursor + entity.size - 4, entity.text + entity.size - 4, 4);
    return cursor + entity.size;
  });
}

std::string EntityEscaper::Escaped(std::string_view text) const {
  std::string result;
  result.resize_and_overwrite(EscapedSize(text), [&](char* out, size_t size) {
    Write(out, text);
    return size;
  });
  return result;
}

}  // namespace duckdb
