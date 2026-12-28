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
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/union.hpp"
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
  const auto size = to - from;
  auto& types_buffer = append_data.GetMainBuffer();
  const auto appended = types_buffer.size();
  types_buffer.resize(appended + size);
  auto* const type_ids = types_buffer.data() + appended;
  const auto tags = UnionVector::GetTags(input).Values<union_tag_t>();
  for (idx_t i = 0; i < size; ++i) {
    const auto tag = tags[from + i];
    type_ids[i] = tag.IsValid() ? tag.GetValue() : union_tag_t{0};
  }
  for (idx_t i = 0; i < append_data.child_data.size(); ++i) {
    append_data.child_data[i]->AppendChild(UnionVector::GetMember(input, i),
                                           from, to, input_size);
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
