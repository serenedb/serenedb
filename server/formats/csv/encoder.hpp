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

#include <span>

#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/utils/string/csv_quoting.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/formats/csv/grammar.hpp"
#include "server/formats/rows/writer.hpp"

namespace duckdb {

class TimestampTzZone;

struct CsvEncoding {
  char delimiter;
  char quote;
  char escape;
  bool newline_before;
  const std::string& null_str;
  const std::vector<bool>& force_quote;
  const ByteSet& specials;
  const std::string& newline;
  const TimestampTzZone* zone = nullptr;
};

struct CsvColumnState;

struct CsvEncodeScratch {
  CsvEncodeScratch();
  ~CsvEncodeScratch();
  std::vector<CsvColumnState> states;
  std::vector<TextColumn> columns;
  TextRows rows;
};

void CsvEncodeChunk(const CsvEncoding& encoding, DataChunk& input,
                    message::Buffer& out, bool first_without_before,
                    CsvEncodeScratch& scratch);
void CsvWriteHeader(CsvQuoting quoting, char delimiter,
                    const std::vector<bool>& force_quote,
                    std::span<const Identifier> names, message::Writer& writer);
void CsvEncodeHeader(const CsvEncoding& encoding,
                     std::span<const Identifier> names, message::Buffer& out);

}  // namespace duckdb
