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

#include <cstdint>
#include <limits>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/list_range.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "server/formats/arrow/appender.hpp"
#include "server/formats/arrow/appender/append_data.hpp"

namespace duckdb {

[[noreturn]] IRS_NO_INLINE inline void ThrowArrowListOffset(idx_t offset,
                                                            bool map) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
    ERR_MSG("Arrow ", map ? "map" : "list", " offset ", offset,
            " exceeds the 32-bit limit of ",
            std::numeric_limits<int32_t>::max()),
    ERR_HINT(
      map ? "Export fewer map entries per batch."
          : "SET arrow_large_buffer_size=true to use 64-bit list offsets."));
}

template<typename Offset = int64_t, bool View = false>
struct ArrowListData {
  static void Initialize(ArrowAppendData& result, const LogicalType& type,
                         idx_t capacity) {
    auto& child_type = ListType::GetChildType(type);
    result.GetMainBuffer().reserve((capacity + !View) * sizeof(Offset));
    if constexpr (View) {
      result.GetAuxBuffer().reserve(capacity * sizeof(Offset));
    }
    auto child_buffer =
      ArrowAppender::InitializeChild(child_type, capacity, result.options);
    result.child_data.push_back(std::move(child_buffer));
  }

  static void Append(ArrowAppendData& append_data, const Vector& input,
                     idx_t from, idx_t to, idx_t) {
    const auto range = AppendOffsets(append_data, input, from, to);
    AppendElements(*append_data.child_data[0], ListVector::GetChild(input),
                   range, range.Select(input, from, to - from));
  }

  static void Finalize(ArrowAppendData& append_data, const LogicalType& type,
                       ArrowArray* result) {
    result->n_buffers = View ? 3 : 2;
    result->buffers[1] = append_data.GetMainBuffer().data();
    if constexpr (View) {
      result->buffers[2] = append_data.GetAuxBuffer().data();
    }

    auto& child_type = ListType::GetChildType(type);
    ArrowAppender::AddChildren(append_data, 1);
    result->children = append_data.child_pointers.data();
    result->n_children = 1;
    append_data.child_arrays[0] = *ArrowAppender::FinalizeChild(
      child_type, std::move(append_data.child_data[0]));
  }

  static void AppendElements(ArrowAppendData& target, const Vector& elements,
                             const ListChildRange& range,
                             const SelectionVector& sel) {
    range.Apply(elements, sel, [&](const Vector& slice) {
      target.AppendChild(slice, 0, range.length, range.length);
    });
  }

  static ListChildRange AppendOffsets(ArrowAppendData& append_data,
                                      const Vector& input, idx_t from,
                                      idx_t to) {
    UnifiedVectorFormat format;
    input.ToUnifiedFormat(format);
    append_data.AppendValidity(format, from, to);
    const auto* data = format.GetData<list_entry_t>();
    const auto rows = append_data.row_count;
    const auto size = to - from;
    const auto base = append_data.child_data[0]->row_count;
    auto& buffer = append_data.GetMainBuffer();
    buffer.resize((rows + size + !View) * sizeof(Offset));
    auto* offsets = buffer.GetData<Offset>() + rows;
    Offset* sizes = nullptr;
    if constexpr (View) {
      auto& aux = append_data.GetAuxBuffer();
      aux.resize((rows + size) * sizeof(Offset));
      sizes = aux.GetData<Offset>() + rows;
    } else {
      offsets[0] = base;
    }
    ListChildRange range;
    for (idx_t i = 0; i < size; ++i) {
      const auto idx = format.sel->get_index(from + i);
      const auto entry =
        format.validity.RowIsValid(idx) ? data[idx] : list_entry_t{0, 0};
      const auto offset = base + range.length;
      if (sizeof(Offset) == sizeof(int32_t) &&
          offset + entry.length > std::numeric_limits<int32_t>::max()) {
        ThrowArrowListOffset(offset + entry.length,
                             input.GetType().id() == LogicalTypeId::MAP);
      }
      range.Add(entry);
      if constexpr (View) {
        offsets[i] = offset;
        sizes[i] = entry.length;
      } else {
        offsets[i + 1] = base + range.length;
      }
    }
    append_data.row_count += size;
    return range;
  }
};

}  // namespace duckdb
