////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/arrow/appender/null_data.hpp"

#include "iresearch/common/arrow/arrow_appender.hpp"

namespace duckdb {

void ArrowNullData::Initialize(ArrowAppendData& result, const LogicalType& type,
                               idx_t capacity) {
  // nop
}

void ArrowNullData::Append(ArrowAppendData& append_data, const Vector& input,
                           idx_t from, idx_t to, idx_t input_size) {
  idx_t size = to - from;
  append_data.row_count += size;
}

void ArrowNullData::Finalize(ArrowAppendData& append_data,
                             const LogicalType& type, ArrowArray* result) {
  result->n_buffers = 0;
}

}  // namespace duckdb
