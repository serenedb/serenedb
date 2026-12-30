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

#include "server/formats/arrow/appender/variant_data.hpp"

#include <algorithm>

#include "server/formats/arrow/appender/struct_data.hpp"
#include "server/formats/arrow/variant.hpp"

namespace duckdb {

void ArrowVariantData::Initialize(ArrowAppendData& result, const LogicalType&,
                                  idx_t capacity) {
  ArrowStructData::Initialize(result, ArrowVariant::StorageType(), capacity);
}

void ArrowVariantData::Append(ArrowAppendData& append_data, const Vector& input,
                              idx_t from, idx_t to) {
  const auto size = to - from;
  // The elements of lists can be more than STANDARD_VECTOR_SIZE
  Vector storage(ArrowVariant::StorageType(),
                 std::max<idx_t>(size, STANDARD_VECTOR_SIZE));
  ArrowVariant::ToStorage(Vector(input, from, to), size, storage);
  ArrowStructData::Append(append_data, storage, 0, size);
}

void ArrowVariantData::Finalize(ArrowAppendData& append_data,
                                const LogicalType&, ArrowArray* result) {
  ArrowStructData::Finalize(append_data, ArrowVariant::StorageType(), result);
}

}  // namespace duckdb
