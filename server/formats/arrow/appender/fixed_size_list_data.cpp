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

#include "server/formats/arrow/appender/fixed_size_list_data.hpp"

#include "iresearch/vector/array.hpp"
#include "server/formats/arrow/appender.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Arrays
//===--------------------------------------------------------------------===//
void ArrowFixedSizeListData::Initialize(ArrowAppendData& result,
                                        const LogicalType& type,
                                        idx_t capacity) {
  auto& child_type = ArrayType::GetChildType(type);
  auto array_size = ArrayType::GetSize(type);
  auto child_buffer = ArrowAppender::InitializeChild(
    child_type, capacity * array_size, result.options);
  result.child_data.push_back(std::move(child_buffer));
}

void ArrowFixedSizeListData::Append(ArrowAppendData& append_data,
                                    const Vector& input, idx_t from, idx_t to) {
  UnifiedVectorFormat format;
  input.ToUnifiedFormat(format);
  idx_t size = to - from;
  append_data.AppendValidity(format, from, to);
  input.Flatten();
  auto array_size = ArrayType::GetSize(input.GetType());
  auto& child_vector = ArrayVector::GetChild(input);
  auto& child_data = *append_data.child_data[0];
  child_data.append_vector(child_data, child_vector, from * array_size,
                           to * array_size);
  append_data.row_count += size;
}

void ArrowFixedSizeListData::Finalize(ArrowAppendData& append_data,
                                      const LogicalType& type,
                                      ArrowArray* result) {
  result->n_buffers = 1;
  append_data.FinalizeChildren(*result, [&](idx_t) -> const LogicalType& {
    return ArrayType::GetChildType(type);
  });
}

}  // namespace duckdb
