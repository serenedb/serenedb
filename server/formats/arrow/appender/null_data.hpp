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

#pragma once

#include "iresearch/vector/vector.hpp"
#include "server/formats/arrow/appender/append_data.hpp"

namespace duckdb {

struct ArrowNullData {
 public:
  static void Initialize(ArrowAppendData& result, const LogicalType& type,
                         idx_t capacity);
  static void Append(ArrowAppendData& append_data, const Vector& input,
                     idx_t from, idx_t to);
  static void Finalize(ArrowAppendData& append_data, const LogicalType& type,
                       ArrowArray* result) {
    result->n_buffers = 0;
  }
};

}  // namespace duckdb
