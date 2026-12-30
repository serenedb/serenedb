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

#include "server/formats/arrow/appender/struct_data.hpp"

#include "iresearch/vector/map.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/formats/arrow/appender.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Structs
//===--------------------------------------------------------------------===//
void ArrowStructData::Initialize(ArrowAppendData& result,
                                 const LogicalType& type, idx_t capacity) {
  auto& children = StructType::GetChildTypes(type);
  for (auto& child : children) {
    auto child_buffer =
      ArrowAppender::InitializeChild(child.second, capacity, result.options);
    result.child_data.push_back(std::move(child_buffer));
  }
}

void ArrowStructData::Append(ArrowAppendData& append_data, const Vector& input,
                             idx_t from, idx_t to) {
  UnifiedVectorFormat format;
  input.ToUnifiedFormat(format);
  idx_t size = to - from;
  append_data.AppendValidity(format, from, to);
  // append the children of the struct
  auto& children = StructVector::GetEntries(input);
  for (idx_t child_idx = 0; child_idx < children.size(); child_idx++) {
    auto& child = children[child_idx];
    auto& child_data = *append_data.child_data[child_idx];
    child_data.append_vector(child_data, child, from, to);
  }
  append_data.row_count += size;
}

void ArrowStructData::Finalize(ArrowAppendData& append_data,
                               const LogicalType& type, ArrowArray* result) {
  result->n_buffers = 1;

  auto& child_types = StructType::GetChildTypes(type);
  append_data.FinalizeChildren(*result, [&](idx_t i) -> const LogicalType& {
    return child_types[i].second;
  });
}

}  // namespace duckdb
