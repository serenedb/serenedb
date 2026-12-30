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

#include "server/formats/arrow/appender/append_data.hpp"
#include "server/formats/arrow/appender/list_data.hpp"

namespace duckdb {

// Arrow MapArray only supports 32-bit offsets. There is no LargeMapArray type
// in Arrow.
struct ArrowMapData : ArrowListData<int32_t> {
  static void Finalize(ArrowAppendData& append_data, const LogicalType& type,
                       ArrowArray* result) {
    ArrowListData<int32_t>::Finalize(append_data, type, result);
    const auto& keys = *result->children[0]->children[0];
    if (keys.null_count > 0) {
      throw std::runtime_error("Arrow doesn't accept NULL keys on Maps");
    }
  }
};

}  // namespace duckdb
