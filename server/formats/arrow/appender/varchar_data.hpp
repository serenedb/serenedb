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

#include "iresearch/types/string_copy.hpp"
#include "iresearch/types/uuid.hpp"
#include "server/formats/arrow/appender/append_data.hpp"
#include "server/formats/arrow/appender/scalar_data.hpp"
#include "server/formats/arrow/string_view_type.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Varchar
//===--------------------------------------------------------------------===//
struct ArrowVarcharConverter {
  static constexpr idx_t WRITE_SLACK = STRING_COPY_SLACK;

  template<typename SRC>
  static idx_t GetLength(const SRC& input) {
    return input.GetSize();
  }

  template<typename SRC>
  static void WriteData(data_ptr_t target, const SRC& input) {
    CopyStringWithSlack(target, input);
  }
};

struct ArrowUUIDConverter {
  static constexpr idx_t WRITE_SLACK = 0;

  template<typename SRC>
  static idx_t GetLength(SRC input) {
    return UUID::STRING_SIZE;
  }

  template<typename SRC>
  static void WriteData(data_ptr_t target, SRC input) {
    UUID::ToString(input, char_ptr_cast(target));
  }
};

template<typename SRC = string_t, typename OP = ArrowVarcharConverter,
         typename BUFTYPE = int64_t>
struct ArrowVarcharData {
  static void Initialize(ArrowAppendData& result, const LogicalType& type,
                         idx_t capacity) {
    result.GetMainBuffer().reserve((capacity + 1) * sizeof(BUFTYPE));
    result.GetAuxBuffer().reserve(capacity);
  }

  static void Append(ArrowAppendData& append_data, const Vector& input,
                     idx_t from, idx_t to) {
    idx_t size = to - from;
    UnifiedVectorFormat format;
    input.ToUnifiedFormat(format);
    append_data.AppendValidity(format, from, to);
    auto& main_buffer = append_data.GetMainBuffer();
    auto& aux_buffer = append_data.GetAuxBuffer();

    // resize the offset buffer - the offset buffer holds the offsets into the
    // child array
    main_buffer.resize((append_data.row_count + size + 1) * sizeof(BUFTYPE));
    const auto* data = UnifiedVectorFormat::GetData<SRC>(format);
    const auto* sel = format.sel->data();
    const auto source_index = [&](idx_t row) {
      return sel ? sel[from + row] : from + row;
    };
    auto offsets = main_buffer.GetData<BUFTYPE>() + append_data.row_count;
    const auto appended = aux_buffer.size();
    auto total = appended;
    offsets[0] = static_cast<BUFTYPE>(total);
    const bool all_valid = format.validity.CannotHaveNull();
    for (idx_t i = 0; i < size; i++) {
      const auto source_idx = source_index(i);
      if (all_valid || format.validity.RowIsValid(source_idx)) {
        total += OP::GetLength(data[source_idx]);
      }
      offsets[i + 1] = static_cast<BUFTYPE>(total);
    }
    if (std::is_same_v<BUFTYPE, int32_t> &&
        total > std::numeric_limits<int32_t>::max()) {
      ThrowTooLong(total);
    }
    aux_buffer.reserve(total + OP::WRITE_SLACK);
    auto aux = aux_buffer.data();
    auto previous = appended;
    for (idx_t i = 0; i < size; i++) {
      const auto current = UnsafeNumericCast<idx_t>(offsets[i + 1]);
      if (current != previous) {
        OP::WriteData(aux + previous, data[source_index(i)]);
      }
      previous = current;
    }
    aux_buffer.resize(total);
    append_data.row_count += size;
  }

  [[noreturn]] static void ThrowTooLong(idx_t total) {
    throw InvalidInputException(
      "Arrow Appender: The maximum total string size for regular string "
      "buffers is "
      "%u but the offset of %lu exceeds this.\n* SET "
      "arrow_large_buffer_size=true to use large string "
      "buffers",
      std::numeric_limits<int32_t>::max(), total);
  }

  static void Finalize(ArrowAppendData& append_data, const LogicalType& type,
                       ArrowArray* result) {
    result->n_buffers = 3;
    result->buffers[1] = append_data.GetMainBuffer().data();
    result->buffers[2] = append_data.GetAuxBuffer().data();
  }
};

struct ArrowVarcharToStringViewData {
  static void Initialize(ArrowAppendData& result, const LogicalType& type,
                         idx_t capacity) {
    result.GetMainBuffer().reserve((capacity) * sizeof(arrow_string_view_t));
    result.GetAuxBuffer().reserve(capacity);
    result.GetBufferSizeBuffer().reserve(sizeof(int64_t));
  }

  static void Append(ArrowAppendData& append_data, const Vector& input,
                     idx_t from, idx_t to) {
    idx_t size = to - from;
    UnifiedVectorFormat format;
    input.ToUnifiedFormat(format);
    append_data.AppendValidity(format, from, to);
    auto& main_buffer = append_data.GetMainBuffer();
    auto& aux_buffer = append_data.GetAuxBuffer();
    main_buffer.resize(main_buffer.size() +
                       sizeof(arrow_string_view_t) * (size));
    // resize the offset buffer - the offset buffer holds the offsets into the
    // child array
    auto data = UnifiedVectorFormat::GetData<string_t>(format);
    for (idx_t i = from; i < to; i++) {
      auto result_idx = append_data.row_count + i - from;
      auto arrow_data = main_buffer.GetData<arrow_string_view_t>();
      auto source_idx = format.sel->get_index(i);
      if (!format.validity.RowIsValid(source_idx)) {
        // We have to set these bytes to 0, for some reason
        arrow_data[result_idx] = arrow_string_view_t(0, "");
        continue;
      }
      // These two are now the same buffer
      idx_t string_length = ArrowVarcharConverter::GetLength(data[source_idx]);
      auto string_data = data[source_idx].GetData();
      if (string_length <= ArrowStringViewConstants::MAX_INLINED_BYTES) {
        // This string is inlined
        //  | Bytes 0-3  | Bytes 4-15                            |
        //  |------------|---------------------------------------|
        //  | length     | data (padded with 0)                  |
        arrow_data[result_idx] = arrow_string_view_t(
          UnsafeNumericCast<int32_t>(string_length), string_data);
      } else {
        // This string is not inlined, we have to check a different buffer and
        // offsets
        //  | Bytes 0-3  | Bytes 4-7  | Bytes 8-11 | Bytes 12-15 |
        //  |------------|------------|------------|-------------|
        //  | length     | prefix     | buf. index | offset      |
        arrow_data[result_idx] = arrow_string_view_t(
          UnsafeNumericCast<int32_t>(string_length), string_data, 0,
          UnsafeNumericCast<int32_t>(append_data.offset));
        auto current_offset = append_data.offset + string_length;
        aux_buffer.reserve(current_offset + ArrowVarcharConverter::WRITE_SLACK);
        ArrowVarcharConverter::WriteData(aux_buffer.data() + append_data.offset,
                                         data[source_idx]);
        append_data.offset = current_offset;
      }
    }
    aux_buffer.resize(append_data.offset);
    append_data.row_count += size;
  }

  static void Finalize(ArrowAppendData& append_data, const LogicalType& type,
                       ArrowArray* result) {
    // We output four buffers
    result->n_buffers = 4;
    // Buffer 0 is the validity mask
    // Buffer 1 is our string views (short/long strings)
    result->buffers[1] = append_data.GetMainBuffer().data();
    // Buffer 2 is our only data buffer, could theoretically be more [ buffers ]
    result->buffers[2] = append_data.GetAuxBuffer().data();
    // Buffer 3 is the data-buffer lengths buffer, and we also populate it in to
    // finalize
    reinterpret_cast<int64_t*>(append_data.GetBufferSizeBuffer().data())[0] =
      UnsafeNumericCast<int64_t>(append_data.offset);
    result->buffers[3] = append_data.GetBufferSizeBuffer().data();
  }
};

}  // namespace duckdb
