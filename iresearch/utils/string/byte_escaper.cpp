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

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

IRS_NO_INLINE void ByteSet::ThrowTooManyGroups() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG("ByteSet holds at most eight different low-nibble patterns"));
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
    case '\n':
      return "&#x0a;";
    case '\t':
      return "&#x09;";
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("No entity is known for the byte ",
                              static_cast<uint8_t>(byte)));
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

const EntityEscaper& EntityEscaper::XmlAttribute() {
  static const EntityEscaper escaper("&<>\"\r\n\t");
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
