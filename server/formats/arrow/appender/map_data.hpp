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

#include "iresearch/vector/list.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/formats/arrow/appender.hpp"
#include "server/formats/arrow/appender/append_data.hpp"
#include "server/formats/arrow/appender/list_data.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Maps
//===--------------------------------------------------------------------===//
template<typename BUFTYPE = int64_t>
struct ArrowMapData {
 public:
  static void Initialize(ArrowAppendData& result, const LogicalType& type,
                         idx_t capacity) {
    // map types are stored in a (too) clever way
    // the main buffer holds the null values and the offsets
    // then we have a single child, which is a struct of the map_type, and the
    // key_type
    result.GetMainBuffer().reserve((capacity + 1) * sizeof(BUFTYPE));

    auto& key_type = MapType::KeyType(type);
    auto& value_type = MapType::ValueType(type);
    auto internal_struct = std::make_unique<ArrowAppendData>(result.options);
    internal_struct->child_data.push_back(
      ArrowAppender::InitializeChild(key_type, capacity, result.options));
    internal_struct->child_data.push_back(
      ArrowAppender::InitializeChild(value_type, capacity, result.options));

    result.child_data.push_back(std::move(internal_struct));
  }

  static void Append(ArrowAppendData& append_data, const Vector& input,
                     idx_t from, idx_t to, idx_t) {
    const auto range =
      ArrowListData<BUFTYPE>::AppendOffsets(append_data, input, from, to);
    const auto sel = range.Select(input, from, to - from);
    auto& struct_data = *append_data.child_data[0];
    const auto& fields = StructVector::GetEntries(ListVector::GetChild(input));
    for (idx_t i = 0; i < fields.size(); ++i) {
      ArrowListData<BUFTYPE>::AppendElements(*struct_data.child_data[i],
                                             fields[i], range, sel);
    }
    struct_data.row_count += range.length;
  }

  static void Finalize(ArrowAppendData& append_data, const LogicalType& type,
                       ArrowArray* result) {
    // set up the main map buffer
    D_ASSERT(result);
    result->n_buffers = 2;
    result->buffers[1] = append_data.GetMainBuffer().data();

    // the main map buffer has a single child: a struct
    ArrowAppender::AddChildren(append_data, 1);
    result->children = append_data.child_pointers.data();
    result->n_children = 1;

    auto& struct_data = *append_data.child_data[0];
    auto struct_result =
      ArrowAppender::FinalizeChild(type, std::move(append_data.child_data[0]));

    // Initialize the struct array data
    const auto struct_child_count = 2;
    ArrowAppender::AddChildren(struct_data, struct_child_count);
    struct_result->children = struct_data.child_pointers.data();
    struct_result->n_buffers = 1;
    struct_result->n_children = struct_child_count;

    append_data.child_arrays[0] = *struct_result;

    D_ASSERT(struct_data.child_data[0]->row_count ==
             struct_data.child_data[1]->row_count);

    auto& key_type = MapType::KeyType(type);
    auto& value_type = MapType::ValueType(type);
    auto key_data = ArrowAppender::FinalizeChild(
      key_type, std::move(struct_data.child_data[0]));
    struct_data.child_arrays[0] = *key_data;
    struct_data.child_arrays[1] = *ArrowAppender::FinalizeChild(
      value_type, std::move(struct_data.child_data[1]));

    // keys cannot have null values
    if (key_data->null_count > 0) {
      throw std::runtime_error("Arrow doesn't accept NULL keys on Maps");
    }
  }
};

}  // namespace duckdb
