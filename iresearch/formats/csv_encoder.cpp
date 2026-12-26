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

#include "iresearch/formats/csv_encoder.hpp"

#include "iresearch/common/number_text.hpp"
#include "iresearch/common/types/cast_helpers.hpp"
#include "iresearch/common/types/decimal.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/formats/nested_text.hpp"
#include "iresearch/formats/value_text.hpp"

namespace duckdb {
namespace {

CsvQuoting QuotingOf(const CsvEncoding& encoding, bool force) {
  return {
    .quote = encoding.quote,
    .escape = encoding.escape,
    .force = force,
    .null_str = encoding.null_str,
    .specials = &encoding.specials,
  };
}

bool ForceQuote(const CsvEncoding& encoding, idx_t column) {
  return column < encoding.force_quote.size() && encoding.force_quote[column];
}

}  // namespace

idx_t CsvEscapes(std::string_view field, char quote, char escape) {
  return escape == '\0' ? 0 : CountSpecials(field, MatchAny(quote, escape));
}

idx_t CsvWriteQuoted(char* out, std::string_view field, char quote,
                     char escape) {
  char* cursor = out;
  *cursor++ = quote;
  if (escape == '\0') {
    memcpy(cursor, field.data(), field.size());
    cursor += field.size();
  } else {
    cursor = WritePrefixed(cursor, field, MatchAny(quote, escape), escape);
  }
  *cursor++ = quote;
  return NumericCast<idx_t>(cursor - out);
}

idx_t CsvQuoteInPlace(char* data, idx_t size, char quote, char escape) {
  const idx_t escapes = CsvEscapes(std::string_view(data, size), quote, escape);
  data[size + escapes + 1] = quote;
  PrefixInPlace(data, size, escapes, 1, MatchAny(quote, escape), escape);
  *data = quote;
  return size + escapes + 2;
}

ByteSet CsvWriteSpecials(char delimiter, char quote, char comment) {
  ByteSet specials;
  specials.Add('\n');
  specials.Add('\r');
  if (comment != '\0') {
    specials.Add(comment);
  }
  specials.Add(delimiter);
  specials.Add(quote);
  return specials;
}

struct CsvColumnState {
  const CsvEncoding* encoding = nullptr;
  UnifiedVectorFormat data;
  ValueTextColumn text;
  TextQuotedColumn strings;
  CsvQuoting quoting{};
};

CsvEncodeScratch::CsvEncodeScratch() = default;
CsvEncodeScratch::~CsvEncodeScratch() = default;

namespace {

TextColumn BindCsvColumn(CsvColumnState& state, Vector& vector, idx_t count) {
  vector.ToUnifiedFormat(state.data);
  const auto& type = vector.GetType();
  if (type.id() == LogicalTypeId::VARCHAR) {
    TextQuotedFraming framing;
    framing.quoting = TextQuoting::Csv;
    framing.null_text = state.encoding->null_str;
    framing.csv = &state.quoting;
    return state.strings.BindStrings(state.data, framing);
  }
  ValueTextFraming framing;
  framing.null_text = state.encoding->null_str;
  framing.zone = state.encoding->zone;
  framing.csv = &state.quoting;
  return state.text.Bind<TextForm::DuckDB>(type, state.data, framing);
}

}  // namespace

void CsvEncodeChunk(const CsvEncoding& encoding, DataChunk& input,
                    message::Buffer& out, bool first_without_before,
                    CsvEncodeScratch& scratch) {
  const idx_t count = input.size();
  if (count == 0) {
    return;
  }
  const idx_t columns = input.ColumnCount();
  scratch.states.resize(columns);
  scratch.columns.resize(columns);
  for (idx_t column = 0; column < columns; column++) {
    auto& state = scratch.states[column];
    state.encoding = &encoding;
    state.quoting = QuotingOf(encoding, ForceQuote(encoding, column));
    scratch.columns[column] = BindCsvColumn(state, input.data[column], count);
  }
  TextRowShape shape;
  shape.delimiter = std::string_view(&encoding.delimiter, 1);
  if (encoding.newline_before) {
    shape.before = encoding.newline;
    shape.first_without_before = first_without_before;
  } else {
    shape.after = encoding.newline;
  }
  scratch.rows.Measure(scratch.columns, 0, count, shape);
  idx_t total = 0;
  for (idx_t row = 0; row < count; row++) {
    total += scratch.rows.RowSize(row);
  }
  message::Writer writer(out);
  writer.Write(total, [&](uint8_t* data) {
    return scratch.rows.Write(scratch.columns, shape, 0, count,
                              char_ptr_cast(data));
  });
  writer.Commit(false);
}

void CsvWriteHeader(CsvQuoting quoting, char delimiter,
                    const std::vector<bool>& force_quote,
                    std::span<const Identifier> names,
                    message::Writer& writer) {
  for (idx_t i = 0; i < names.size(); i++) {
    if (i > 0) {
      writer.Write(std::string_view(&delimiter, 1));
    }
    auto& name = names[i];
    quoting.force = i < force_quote.size() && force_quote[i];
    const std::string_view text(name.c_str(), name.size());
    uint32_t size = 0;
    const auto quoted = CsvClassify(quoting, *quoting.specials, text, size);
    writer.Write(size, [&](uint8_t* data) {
      return NumericCast<size_t>(
        CsvWriteClassified(quoting, char_ptr_cast(data), text, quoted) -
        char_ptr_cast(data));
    });
  }
}

void CsvEncodeHeader(const CsvEncoding& encoding,
                     const std::vector<Identifier>& names,
                     message::Buffer& out) {
  message::Writer writer(out);
  CsvWriteHeader(QuotingOf(encoding, false), encoding.delimiter,
                 encoding.force_quote, names, writer);
  writer.Commit(false);
}

}  // namespace duckdb
