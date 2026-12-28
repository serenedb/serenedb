////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/formats/arrow/appender/bool_data.hpp"

#include "server/formats/arrow/appender.hpp"

namespace duckdb {

void ArrowBoolData::Initialize(ArrowAppendData& result, const LogicalType& type,
                               idx_t capacity) {
  auto byte_count = (capacity + 7) / 8;
  result.GetMainBuffer().reserve(byte_count);
}

void ArrowBoolData::Append(ArrowAppendData& append_data, const Vector& input,
                           idx_t from, idx_t to) {
  UnifiedVectorFormat format;
  input.ToUnifiedFormat(format);
  append_data.AppendValidity(format, from, to);
  const auto size = to - from;
  auto& main_buffer = append_data.GetMainBuffer();
  main_buffer.resize((append_data.row_count + size + 7) / 8, 0);
  const auto* values = format.GetData<bool>();
  auto* bits = main_buffer.GetData<uint8_t>();
  for (idx_t i = 0; i < size; i++) {
    const auto source = format.sel->get_index(from + i);
    const auto row = append_data.row_count + i;
    const bool value = format.validity.RowIsValid(source) && values[source];
    bits[row / 8] |= static_cast<uint8_t>(value << (row % 8));
  }
  append_data.row_count += size;
}

void ArrowBoolData::Finalize(ArrowAppendData& append_data,
                             const LogicalType& type, ArrowArray* result) {
  result->n_buffers = 2;
  result->buffers[1] = append_data.GetMainBuffer().data();
}

}  // namespace duckdb
