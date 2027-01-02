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
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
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
    auto offsets = main_buffer.GetData<BUFTYPE>() + append_data.row_count;
    const auto appended = aux_buffer.size();
    auto total = appended;
    offsets[0] = static_cast<BUFTYPE>(total);
    const bool all_valid = format.validity.CannotHaveNull();
    ForEachValue(format, from, size, [&](idx_t row, idx_t index) {
      if (all_valid || format.validity.RowIsValid(index)) {
        total += OP::GetLength(data[index]);
      }
      offsets[row + 1] = static_cast<BUFTYPE>(total);
    });
    if (std::is_same_v<BUFTYPE, int32_t> &&
        total > std::numeric_limits<int32_t>::max()) {
      ThrowTooLong(total);
    }
    aux_buffer.reserve(total + OP::WRITE_SLACK);
    auto aux = aux_buffer.data();
    auto previous = appended;
    ForEachValue(format, from, size, [&](idx_t row, idx_t index) {
      const auto current = UnsafeNumericCast<idx_t>(offsets[row + 1]);
      if (current != previous) {
        OP::WriteData(aux + previous, data[index]);
      }
      previous = current;
    });
    aux_buffer.resize(total);
    append_data.row_count += size;
  }

  [[noreturn]] static void ThrowTooLong(idx_t total) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
      ERR_MSG("Arrow Appender: The maximum total string size for regular "
              "string buffers is ",
              std::numeric_limits<int32_t>::max(), " but the offset of ", total,
              " exceeds this"),
      ERR_HINT("SET arrow_large_buffer_size=true to use large string "
               "buffers."));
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
    const auto size = to - from;
    UnifiedVectorFormat format;
    input.ToUnifiedFormat(format);
    append_data.AppendValidity(format, from, to);
    const auto* strings = UnifiedVectorFormat::GetData<string_t>(format);

    auto end = append_data.offset;
    ForEachValue(format, from, size, [&](idx_t, idx_t index) {
      if (format.validity.RowIsValid(index) && !strings[index].IsInlined()) {
        end += strings[index].GetSize();
      }
    });
    if (end > std::numeric_limits<int32_t>::max()) {
      ThrowTooLong(end);
    }
    auto& aux_buffer = append_data.GetAuxBuffer();
    aux_buffer.reserve(end + ArrowVarcharConverter::WRITE_SLACK);
    aux_buffer.resize(end);

    auto& main_buffer = append_data.GetMainBuffer();
    main_buffer.resize(main_buffer.size() + sizeof(arrow_string_view_t) * size);
    auto* views =
      main_buffer.GetData<arrow_string_view_t>() + append_data.row_count;
    auto* text = aux_buffer.data();
    auto offset = append_data.offset;
    ForEachValue(format, from, size, [&](idx_t row, idx_t index) {
      if (!format.validity.RowIsValid(index)) {
        views[row] = {};
        return;
      }
      const auto& string = strings[index];
      views[row] =
        arrow_string_view_t::Of(string, static_cast<int32_t>(offset));
      if (!string.IsInlined()) {
        ArrowVarcharConverter::WriteData(text + offset, string);
        offset += string.GetSize();
      }
    });
    append_data.offset = end;
    append_data.row_count += size;
  }

  [[noreturn]] static void ThrowTooLong(idx_t total) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
      ERR_MSG("Arrow Appender: binary views can point to at most ",
              std::numeric_limits<int32_t>::max(),
              " bytes, but the values of one array have ", total),
      ERR_HINT("SET arrow_output_version='1.0' to use regular binary "
               "buffers."));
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
