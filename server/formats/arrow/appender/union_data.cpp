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

#include "server/formats/arrow/appender/union_data.hpp"

#include "iresearch/utils/math/numeric_cast.hpp"
#include "server/formats/arrow/appender.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Unions
//===--------------------------------------------------------------------===//
void ArrowUnionData::Initialize(ArrowAppendData& result,
                                const LogicalType& type, idx_t capacity) {
  result.GetMainBuffer().reserve(capacity * sizeof(int8_t));

  for (auto& child : UnionType::CopyMemberTypes(type)) {
    auto child_buffer =
      ArrowAppender::InitializeChild(child.second, capacity, result.options);
    result.child_data.push_back(std::move(child_buffer));
  }
}

void ArrowUnionData::Append(ArrowAppendData& append_data, const Vector& input,
                            idx_t from, idx_t to, idx_t input_size) {
  UnifiedVectorFormat format;
  input.ToUnifiedFormat(format);
  idx_t size = to - from;

  auto& types_buffer = append_data.GetMainBuffer();

  std::vector<Vector> child_vectors;
  for (const auto& child : UnionType::CopyMemberTypes(input.GetType())) {
    child_vectors.emplace_back(child.second, size);
  }

  for (idx_t i = 0; i < size; i++) {
    auto input_idx = from + i;
    const auto& val = input.GetValue(input_idx);

    idx_t tag = 0;
    Value resolved_value(nullptr);
    if (!val.IsNull()) {
      tag = UnionValue::GetTag(val);

      resolved_value = UnionValue::GetValue(val);
    }

    for (idx_t child_idx = 0; child_idx < child_vectors.size(); child_idx++) {
      child_vectors[child_idx].SetValue(
        i, child_idx == tag ? resolved_value : Value(nullptr));
    }
    types_buffer.push_back<data_t>(NumericCast<data_t>(tag));
  }

  for (idx_t child_idx = 0; child_idx < child_vectors.size(); child_idx++) {
    auto& child_buffer = append_data.child_data[child_idx];
    auto& child = child_vectors[child_idx];
    child_buffer->AppendChild(child, 0, size, size);
  }
  append_data.row_count += size;
}

void ArrowUnionData::Finalize(ArrowAppendData& append_data,
                              const LogicalType& type, ArrowArray* result) {
  result->n_buffers = 1;
  result->buffers[0] = append_data.GetMainBuffer().data();

  auto& child_types = UnionType::CopyMemberTypes(type);
  ArrowAppender::AddChildren(append_data, child_types.size());
  result->children = append_data.child_pointers.data();
  result->n_children = NumericCast<int64_t>(child_types.size());
  for (idx_t i = 0; i < child_types.size(); i++) {
    auto& child_type = child_types[i].second;
    append_data.child_arrays[i] = *ArrowAppender::FinalizeChild(
      child_type, std::move(append_data.child_data[i]));
  }
}

}  // namespace duckdb
