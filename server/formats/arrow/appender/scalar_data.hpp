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

#include <absl/base/internal/endian.h>

#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/formats/arrow/appender/append_data.hpp"
#include "server/formats/arrow/scan.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Scalar Types
//===--------------------------------------------------------------------===//
struct ArrowScalarConverter {
  template<typename TGT, typename SRC>
  static TGT Operation(SRC input) {
    return input;
  }
};

struct ArrowIntervalConverter {
  template<typename TGT, typename SRC>
  static TGT Operation(SRC input) {
    ArrowInterval result;
    result.months = input.months;
    result.days = input.days;
    if (!TryMultiplyOperator::Operation(input.micros, Interval::NANOS_PER_MICRO,
                                        result.nanoseconds)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
        ERR_MSG("Could not convert INTERVAL to Arrow: ", input.micros,
                " microseconds exceeds the range of the Arrow interval's "
                "nanosecond field"));
    }
    return result;
  }
};

struct ArrowTimeTzConverter {
  template<typename TGT, typename SRC>
  static TGT Operation(SRC input) {
    return input.time().value;
  }
};

struct ArrowUUIDBlobConverter {
  template<typename TGT, typename SRC>
  static TGT Operation(hugeint_t input) {
    // Turn into big-end
    auto upper = absl::big_endian::FromHost64(input.lower);
    // flip Upper MSD
    auto lower = absl::big_endian::FromHost64(
      static_cast<uint64_t>(input.upper) ^ (static_cast<uint64_t>(1) << 63));
    return {static_cast<int64_t>(upper), lower};
  }
};

template<typename TGT, typename SRC = TGT, typename OP = ArrowScalarConverter>
struct ArrowScalarBaseData {
  static void Append(ArrowAppendData& append_data, const Vector& input,
                     idx_t from, idx_t to) {
    D_ASSERT(to >= from);
    idx_t size = to - from;
    UnifiedVectorFormat format;
    input.ToUnifiedFormat(format);

    // append the validity mask
    append_data.AppendValidity(format, from, to);

    // append the main data
    auto& main_buffer = append_data.GetMainBuffer();
    main_buffer.resize(main_buffer.size() + sizeof(TGT) * size);
    const auto* data = UnifiedVectorFormat::GetData<SRC>(format);
    auto* target = main_buffer.GetData<TGT>() + append_data.row_count;
    if (format.validity.CannotHaveNull()) {
      ForEachValue(format, from, size, [&](idx_t row, idx_t index) {
        target[row] = OP::template Operation<TGT, SRC>(data[index]);
      });
    } else {
      ForEachValue(format, from, size, [&](idx_t row, idx_t index) {
        target[row] = format.validity.RowIsValid(index)
                        ? OP::template Operation<TGT, SRC>(data[index])
                        : TGT();
      });
    }
    append_data.row_count += size;
  }
};

template<typename TGT, typename SRC = TGT, typename OP = ArrowScalarConverter>
struct ArrowScalarData : public ArrowScalarBaseData<TGT, SRC, OP> {
  static void Initialize(ArrowAppendData& result, const LogicalType& type,
                         idx_t capacity) {
    result.GetMainBuffer().reserve(capacity * sizeof(TGT));
  }

  static void Finalize(ArrowAppendData& append_data, const LogicalType& type,
                       ArrowArray* result) {
    result->n_buffers = 2;
    result->buffers[1] = append_data.GetMainBuffer().data();
  }
};

}  // namespace duckdb
