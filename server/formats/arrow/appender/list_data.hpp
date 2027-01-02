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

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/formats/arrow/appender.hpp"
#include "server/formats/arrow/appender/append_data.hpp"

namespace duckdb {

template<typename BUFTYPE, bool VIEW = false>
struct ArrowListData {
 public:
  static void Initialize(ArrowAppendData& result, const LogicalType& type,
                         idx_t capacity) {
    result.GetMainBuffer().reserve((capacity + !VIEW) * sizeof(BUFTYPE));
    if constexpr (VIEW) {
      result.GetAuxBuffer().reserve(capacity * sizeof(BUFTYPE));
    }
    result.child_data.push_back(ArrowAppender::InitializeChild(
      ListType::GetChildType(type), capacity, result.options));
  }

  static void Append(ArrowAppendData& append_data, const Vector& input,
                     idx_t from, idx_t to) {
    UnifiedVectorFormat format;
    input.ToUnifiedFormat(format);
    append_data.AppendValidity(format, from, to);
    const auto* lists = UnifiedVectorFormat::GetData<list_entry_t>(format);
    const auto size = to - from;
    const auto end = append_data.row_count + size;
    auto& main_buffer = append_data.GetMainBuffer();
    main_buffer.resize((end + !VIEW) * sizeof(BUFTYPE));
    auto* offsets = main_buffer.GetData<BUFTYPE>() + append_data.row_count;
    BUFTYPE* sizes = nullptr;
    if constexpr (VIEW) {
      auto& aux_buffer = append_data.GetAuxBuffer();
      aux_buffer.resize(end * sizeof(BUFTYPE));
      sizes = aux_buffer.GetData<BUFTYPE>() + append_data.row_count;
    }

    auto& child_data = *append_data.child_data[0];
    auto total = child_data.row_count;
    idx_t first = 0;
    idx_t next = 0;
    bool in_order = true;
    for (idx_t i = 0; i < size; i++) {
      const auto row = format.sel->get_index(from + i);
      const auto list =
        format.validity.RowIsValid(row) ? lists[row] : list_entry_t(0, 0);
      offsets[i] = static_cast<BUFTYPE>(total);
      if constexpr (VIEW) {
        sizes[i] = static_cast<BUFTYPE>(list.length);
      }
      if (list.length == 0) {
        continue;
      }
      if (total == child_data.row_count) {
        first = next = list.offset;
      }
      in_order &= list.offset == next;
      next = list.offset + list.length;
      total += list.length;
    }
    if constexpr (!VIEW) {
      offsets[size] = static_cast<BUFTYPE>(total);
    }
    if (std::is_same_v<BUFTYPE, int32_t> &&
        total > std::numeric_limits<int32_t>::max()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
        ERR_MSG("Arrow Appender: The maximum combined list offset for "
                "regular list buffers is ",
                std::numeric_limits<int32_t>::max(), " but the offset of ",
                total, " exceeds this"),
        ERR_HINT(input.GetType().id() == LogicalTypeId::MAP
                   ? ""
                   : "SET arrow_large_buffer_size=true to use large list "
                     "buffers."));
    }

    auto& child = ListVector::GetChild(input);
    if (in_order) {
      child_data.append_vector(child_data, child, first, next);
    } else {
      using irs::simd::U32x8;
      constexpr auto LANES = irs::simd::kLanes<U32x8>;
      const auto elements = total - child_data.row_count;
      SelectionVector rows(elements + LANES);
      auto* target = rows.data();
      for (idx_t i = 0; i < size; i++) {
        const auto length =
          static_cast<idx_t>(VIEW ? sizes[i] : offsets[i + 1] - offsets[i]);
        const auto list = lists[format.sel->get_index(from + i)];
        const auto numbers =
          irs::simd::Iota<U32x8>() + static_cast<sel_t>(list.offset);
        for (idx_t k = 0; k < length; k += LANES) {
          irs::simd::Store(target + k, numbers + static_cast<sel_t>(k));
        }
        target += length;
      }
      child_data.append_vector(child_data, Vector(child, rows, elements), 0,
                               elements);
    }
    append_data.row_count = end;
  }

  static void Finalize(ArrowAppendData& append_data, const LogicalType& type,
                       ArrowArray* result) {
    result->n_buffers = VIEW ? 3 : 2;
    result->buffers[1] = append_data.GetMainBuffer().data();
    if constexpr (VIEW) {
      result->buffers[2] = append_data.GetAuxBuffer().data();
    }
    append_data.FinalizeChildren(*result, [&](idx_t) -> const LogicalType& {
      return ListType::GetChildType(type);
    });
  }
};

}  // namespace duckdb
