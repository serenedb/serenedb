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
#include "iresearch/utils/error/conversion_exception.hpp"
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
      throw ConversionException(
        "Could not convert INTERVAL to Arrow: %lld microseconds exceeds the "
        "range of the Arrow interval's nanosecond field",
        input.micros);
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
                     idx_t from, idx_t to, idx_t input_size) {
    D_ASSERT(to >= from);
    idx_t size = to - from;
    D_ASSERT(size <= input_size);
    UnifiedVectorFormat format;
    input.ToUnifiedFormat(format);

    // append the validity mask
    append_data.AppendValidity(format, from, to);

    // append the main data
    auto& main_buffer = append_data.GetMainBuffer();
    main_buffer.resize(main_buffer.size() + sizeof(TGT) * size);
    auto data = UnifiedVectorFormat::GetData<SRC>(format);
    auto result_data = main_buffer.GetData<TGT>();

    if (!format.validity.CanHaveNull()) {
      for (idx_t i = from; i < to; i++) {
        auto source_idx = format.sel->get_index(i);
        result_data[append_data.row_count + i - from] =
          OP::template Operation<TGT, SRC>(data[source_idx]);
      }
    } else {
      for (idx_t i = from; i < to; i++) {
        auto source_idx = format.sel->get_index(i);
        auto result_idx = append_data.row_count + i - from;
        if (!format.validity.RowIsValid(source_idx)) {
          result_data[result_idx] = TGT();
          continue;
        }
        result_data[result_idx] =
          OP::template Operation<TGT, SRC>(data[source_idx]);
      }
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
