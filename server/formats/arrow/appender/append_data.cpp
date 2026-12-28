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

#include "server/formats/arrow/appender/append_data.hpp"

#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/validity_mask.hpp"

namespace duckdb {

void ArrowAppendData::AppendValidity(const UnifiedVectorFormat& format,
                                     idx_t from, idx_t to) {
  if (null_count == 0 && format.validity.CannotHaveNull()) {
    return;
  }
  const auto rows = row_count + to - from;
  auto& buffer = GetValidityBuffer();
  buffer.resize(ValidityMask::ValidityMaskSize(rows), 0xFF);
  ValidityMask mask(buffer.GetData<validity_t>(), rows);
  mask.CopySel(format.validity, *format.sel, from, row_count, to - from);
  null_count += to - from - mask.CountValid(row_count, rows);
}

void ArrowAppendData::AppendChild(const Vector& input, idx_t from, idx_t to) {
  if (!extension_data || !extension_data->duckdb_to_arrow) {
    append_vector(*this, input, from, to);
    return;
  }
  // Convert the DuckDB-typed input into the extension's internal Arrow type
  // before handing it to the (internal-typed) child appender. Size the internal
  // vector to the rows: container children can exceed STANDARD_VECTOR_SIZE
  // (e.g. a 2048-row LIST whose elements average two entries).
  const auto size = to - from;
  Vector internal(extension_data->GetInternalType(),
                  std::max<idx_t>(size, STANDARD_VECTOR_SIZE));
  extension_data->duckdb_to_arrow(*options.client_context,
                                  Vector(input, from, to), internal, size);
  append_vector(*this, internal, 0, size);
}

}  // namespace duckdb
