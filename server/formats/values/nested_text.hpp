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

#include <string_view>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/utils/string/csv_quoting.hpp"
#include "server/formats/rows/writer.hpp"

namespace duckdb {

class TextEscaping {
 public:
  TextEscaping() : TextEscaping("\"", 1, '\0', false) {}
  TextEscaping(std::string quote, uint32_t backslashes, char delimiter,
               bool controls, char comment = '\0');

  TextEscaping InArray() const;
  TextEscaping InRecord() const {
    return TextEscaping(quote + quote, backslashes * 2, delimiter, controls,
                        comment);
  }

  const std::string& Quote() const { return quote; }
  char Delimiter() const { return delimiter; }
  bool Identity() const { return identity; }

  idx_t Size(std::string_view raw) const {
    return identity ? raw.size() : EscapedLength(raw);
  }
  char* Write(char* out, std::string_view raw) const;
  idx_t EscapedLength(std::string_view raw) const;
  char* EscapeTo(char* out, std::string_view raw) const;
  std::string Escape(std::string_view raw) const;

 private:
  std::string quote;
  uint32_t backslashes;
  char delimiter;
  char comment;
  bool controls;
  bool identity;
  ByteSet specials;
};

enum class TextQuoting : uint8_t {
  None,
  Array,
  Record,
  Csv,
};

ByteSet TextQuotingSpecials(TextQuoting quoting, char separator);

struct TextQuotedFraming {
  TextQuoting quoting = TextQuoting::None;
  char separator = ',';
  const TextEscaping* escaping = nullptr;
  std::string_view wrap;
  std::string_view null_text;
  const CsvQuoting* csv = nullptr;
};

class TextQuotedColumn {
 public:
  TextColumn BindStrings(const UnifiedVectorFormat& strings,
                         const TextQuotedFraming& framing);
  TextColumn BindRendered(const TextColumn& raw,
                          const UnifiedVectorFormat& rows,
                          const TextQuotedFraming& framing);

 private:
  template<bool RENDERED>
  TextColumn Bind(const UnifiedVectorFormat& rows,
                  const TextQuotedFraming& framing);
  template<bool RENDERED>
  std::string_view View(idx_t slot, idx_t idx) const;
  void Render(idx_t begin, idx_t count);
  template<TextQuoting QUOTING, bool RENDERED, bool FORCE, uint8_t CHECKS>
  static void Size(const TextColumn& column, idx_t begin, idx_t count,
                   uint32_t* sizes);
  template<TextQuoting QUOTING, bool RENDERED>
  static void Write(const TextColumn& column, idx_t begin, idx_t count,
                    char** cursors);
  template<bool RENDERED>
  static void SizePlain(const TextColumn& column, idx_t begin, idx_t count,
                        uint32_t* sizes);
  template<bool RENDERED>
  static void WritePlain(const TextColumn& column, idx_t begin, idx_t count,
                         char** cursors);

  TextQuotedFraming config;
  ByteSet quotes;
  const UnifiedVectorFormat* row_data = nullptr;
  TextColumn raw;
  idx_t first = 0;
  irs::ScratchVector<uint32_t> raw_sizes;
  irs::ScratchVector<idx_t> offsets;
  irs::TrackedString scratch;
  irs::ScratchVector<char*> raw_cursors;
  irs::ScratchVector<uint8_t> classes;
};

}  // namespace duckdb
