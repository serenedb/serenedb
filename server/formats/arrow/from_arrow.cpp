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

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <limits>
#include <span>

#include "iresearch/types/blob.hpp"
#include "iresearch/types/limits.hpp"
#include "iresearch/types/logical_type_axis.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/compression/bitpacking.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/union.hpp"
#include "server/formats/arrow/aux_data.hpp"
#include "server/formats/arrow/geoarrow.hpp"
#include "server/formats/arrow/scan.hpp"
#include "server/formats/arrow/string_view_type.hpp"
#include "server/formats/arrow/variant.hpp"
#include "server/formats/values/parsers.hpp"
#include "simdutf.h"

namespace duckdb {

idx_t GetEffectiveOffset(const ArrowArray& array, int64_t parent_offset,
                         idx_t chunk_offset, int64_t nested_offset = -1) {
  if (nested_offset != -1) {
    // The parent of this array is a list
    // We just ignore the parent offset, it's already applied to the list
    return UnsafeNumericCast<idx_t>(array.offset + nested_offset);
  }
  // Parent offset is set in the case of a struct, it applies to all child
  // arrays 'chunk_offset' is how much of the chunk we've already scanned, in
  // case the chunk size exceeds STANDARD_VECTOR_SIZE
  return UnsafeNumericCast<idx_t>(array.offset + parent_offset) + chunk_offset;
}

template<typename T>
T* ArrowBufferData(ArrowArray& array, idx_t buffer_idx) {
  return (T*)array.buffers[buffer_idx];  // NOLINT
}

namespace {

bool HasValidityBitmap(const ArrowArray& array) {
  return array.null_count != 0 && array.n_buffers > 0 && array.buffers[0];
}

void CopyArrowValidity(ValidityMask& mask, const ArrowArray& array,
                       idx_t offset, idx_t count) {
  if (!HasValidityBitmap(array)) {
    return;
  }
  mask.EnsureWritable();
  auto* target = mask.GetData();
  const auto* source =
    static_cast<const uint8_t*>(array.buffers[0]) + offset / 8;
  const auto shift = offset % 8;
  const auto bytes = (count + 7) / 8;
  if (shift == 0) {
    std::memcpy(target, source, bytes);
  } else {
    auto* out = reinterpret_cast<uint8_t*>(target);
    const auto last = (shift + count - 1) / 8;
    for (idx_t i = 0; i < last; ++i) {
      out[i] =
        static_cast<uint8_t>(absl::little_endian::Load16(source + i) >> shift);
    }
    if (last < bytes) {
      out[last] = source[last] >> shift;
    }
  }
}

}  // namespace

void ArrowToDuckDBConversion::SetValidityMask(Vector& vector, ArrowArray& array,
                                              idx_t chunk_offset, idx_t size,
                                              int64_t parent_offset,
                                              int64_t nested_offset) {
  D_ASSERT(vector.GetVectorType() == VectorType::FLAT_VECTOR);
  const auto offset =
    GetEffectiveOffset(array, parent_offset, chunk_offset, nested_offset);
  CopyArrowValidity(FlatVector::ValidityMutable(vector), array, offset, size);
}

namespace {

struct ArrowListOffsetData {
  idx_t list_size = 0;
  idx_t start_offset = 0;
};

struct ArrowSliceRows {
  static constexpr bool SELECTED = false;

  idx_t operator[](idx_t row) const { return row; }
};

struct ArrowSelectedRows {
  static constexpr bool SELECTED = true;

  idx_t operator[](idx_t row) const { return sel.get_index(row); }

  const SelectionVector& sel;
};

}  // namespace

template<typename ROWS>
static void SetValidityRows(Vector& vector, ArrowArray& array,
                            idx_t chunk_offset, idx_t size,
                            int64_t parent_offset, int64_t nested_offset,
                            const ROWS& rows) {
  if constexpr (ROWS::SELECTED) {
    if (!HasValidityBitmap(array)) {
      return;
    }
    auto& mask = FlatVector::ValidityMutable(vector);
    auto bit_offset =
      GetEffectiveOffset(array, parent_offset, chunk_offset, nested_offset);
    auto bits = ArrowBufferData<uint8_t>(array, 0);
    mask.EnsureWritable();
    for (idx_t row = 0; row < size; row++) {
      auto bit = bit_offset + rows[row];
      mask.Set(row, bits[bit / 8] & (1 << (bit % 8)));
    }
  } else {
    ArrowToDuckDBConversion::SetValidityMask(vector, array, chunk_offset, size,
                                             parent_offset, nested_offset);
  }
}

template<typename T, typename ROWS>
static void GatherValues(data_ptr_t target, const_data_ptr_t source, idx_t size,
                         const ROWS& rows) {
  auto result = reinterpret_cast<T*>(target);
  auto values = reinterpret_cast<const T*>(source);
  for (idx_t row = 0; row < size; row++) {
    result[row] = values[rows[row]];
  }
}

template<typename ROWS>
static void SetDirectData(Vector& vector, data_ptr_t data, idx_t size,
                          const ROWS& rows) {
  if constexpr (ROWS::SELECTED) {
    auto target = FlatVector::GetDataMutable(vector);
    auto width = GetTypeIdSize(vector.GetType().InternalType());
    switch (width) {
      case 1:
        GatherValues<uint8_t>(target, data, size, rows);
        break;
      case 2:
        GatherValues<uint16_t>(target, data, size, rows);
        break;
      case 4:
        GatherValues<uint32_t>(target, data, size, rows);
        break;
      case 8:
        GatherValues<uint64_t>(target, data, size, rows);
        break;
      case 16:
        GatherValues<hugeint_t>(target, data, size, rows);
        break;
      default:
        for (idx_t row = 0; row < size; row++) {
          memcpy(target + row * width, data + rows[row] * width, width);
        }
    }
  } else {
    FlatVector::SetData(vector, data, count_t(size));
  }
}

template<typename BUFFER_TYPE>
static ArrowListOffsetData ConvertArrowListOffsetsTemplated(
  Vector& vector, ArrowArray& array, idx_t size, idx_t effective_offset) {
  ArrowListOffsetData result;
  auto& start_offset = result.start_offset;
  auto& list_size = result.list_size;

  if (size == 0) {
    start_offset = 0;
    list_size = 0;
    return result;
  }

  idx_t cur_offset = 0;
  auto offsets = ArrowBufferData<BUFFER_TYPE>(array, 1) + effective_offset;
  start_offset = offsets[0];
  auto list_data = FlatVector::Writer<list_entry_t>(vector, size);
  for (idx_t i = 0; i < size; i++) {
    list_entry_t le;
    le.offset = cur_offset;
    le.length = offsets[i + 1] - offsets[i];
    cur_offset += le.length;
    list_data.WriteValue(le);
  }
  list_size = offsets[size];
  list_size -= start_offset;
  return result;
}

template<typename BUFFER_TYPE>
static ArrowListOffsetData ConvertArrowListViewOffsetsTemplated(
  Vector& vector, ArrowArray& array, idx_t size, idx_t effective_offset) {
  ArrowListOffsetData result;
  auto& start_offset = result.start_offset;
  auto& list_size = result.list_size;

  list_size = 0;
  auto offsets = ArrowBufferData<BUFFER_TYPE>(array, 1) + effective_offset;
  auto sizes = ArrowBufferData<BUFFER_TYPE>(array, 2) + effective_offset;

  // In ListArrays the offsets have to be sequential
  // ListViewArrays do not have this same constraint
  // for that reason we need to keep track of the lowest offset, so we can skip
  // all the data that comes before it when we scan the child data

  bool has_non_empty_entry = false;
  BUFFER_TYPE lowest_offset = 0;
  BUFFER_TYPE highest_offset = 0;
  auto list_data = FlatVector::GetDataMutable<list_entry_t>(vector);
  for (idx_t i = 0; i < size; i++) {
    auto& le = list_data[i];
    le.offset = offsets[i];
    le.length = sizes[i];
    if (le.length != 0) {
      auto end_offset = offsets[i] + sizes[i];
      if (!has_non_empty_entry) {
        lowest_offset = offsets[i];
        highest_offset = end_offset;
        has_non_empty_entry = true;
      } else {
        lowest_offset = std::min(lowest_offset, offsets[i]);
        highest_offset = std::max(highest_offset, end_offset);
      }
    }
  }
  start_offset = has_non_empty_entry ? lowest_offset : 0;
  list_size = has_non_empty_entry ? highest_offset - lowest_offset : 0;
  for (idx_t i = 0; i < size; i++) {
    auto& le = list_data[i];
    le.offset = le.length == 0 ? 0 : le.offset - start_offset;
  }
  return result;
}

static ArrowListOffsetData ConvertArrowListOffsets(Vector& vector,
                                                   ArrowArray& array,
                                                   idx_t size,
                                                   const ArrowType& arrow_type,
                                                   idx_t effective_offset) {
  auto& list_info = arrow_type.GetTypeInfo<ArrowListInfo>();
  auto size_type = list_info.GetSizeType();
  if (list_info.IsView()) {
    if (size_type == ArrowVariableSizeType::NORMAL) {
      return ConvertArrowListViewOffsetsTemplated<uint32_t>(vector, array, size,
                                                            effective_offset);
    } else {
      D_ASSERT(size_type == ArrowVariableSizeType::SUPER_SIZE);
      return ConvertArrowListViewOffsetsTemplated<uint64_t>(vector, array, size,
                                                            effective_offset);
    }
  } else {
    if (size_type == ArrowVariableSizeType::NORMAL) {
      return ConvertArrowListOffsetsTemplated<uint32_t>(vector, array, size,
                                                        effective_offset);
    } else {
      D_ASSERT(size_type == ArrowVariableSizeType::SUPER_SIZE);
      return ConvertArrowListOffsetsTemplated<uint64_t>(vector, array, size,
                                                        effective_offset);
    }
  }
}

static void ArrowToDuckDBList(Vector& vector, ArrowArray& array,
                              idx_t chunk_offset,
                              ArrowArrayScanState& array_state, idx_t size,
                              const ArrowType& arrow_type,
                              int64_t nested_offset,
                              const ValidityMask* parent_mask,
                              int64_t parent_offset) {
  auto& list_info = arrow_type.GetTypeInfo<ArrowListInfo>();
  ArrowToDuckDBConversion::SetValidityMask(vector, array, chunk_offset, size,
                                           parent_offset, nested_offset);

  auto effective_offset =
    GetEffectiveOffset(array, parent_offset, chunk_offset, nested_offset);
  auto list_data =
    ConvertArrowListOffsets(vector, array, size, arrow_type, effective_offset);
  auto& start_offset = list_data.start_offset;
  auto& list_size = list_data.list_size;

  ListVector::Reserve(vector, list_size);
  ListVector::SetListSize(vector, list_size);
  auto& child_vector = ListVector::GetChildMutable(vector);
  ArrowToDuckDBConversion::SetValidityMask(
    child_vector, *array.children[0], chunk_offset, list_size, array.offset,
    NumericCast<int64_t>(start_offset));
  auto& list_mask = FlatVector::ValidityMutable(vector);
  if (parent_mask) {
    //! Since this List is owned by a struct we must guarantee their validity
    //! map matches on Null
    list_mask.IntersectWith(*parent_mask, size);
  }
  auto& child_state = array_state.GetChild(0);
  auto& child_array = *array.children[0];
  auto& child_type = list_info.GetChild();

  if (list_size != 0) {
    ArrowToDuckDBConversion::ColumnArrowToDuckDBEncoded(
      child_vector, child_array, chunk_offset, child_state, list_size,
      child_type, NumericCast<int64_t>(start_offset));
  }
}

static void NullElementsOfNullArrays(const ValidityMask& arrays,
                                     idx_t array_size, idx_t count,
                                     Vector& elements) {
  if (arrays.CannotHaveNull()) {
    return;
  }
  auto& validity = FlatVector::ValidityMutable(elements);
  for (idx_t i = 0; i < count; i++) {
    if (!arrays.RowIsValid(i)) {
      validity.SetInvalidRange(i * array_size, (i + 1) * array_size);
    }
  }
}

static void ArrowToDuckDBArray(Vector& vector, ArrowArray& array,
                               idx_t chunk_offset,
                               ArrowArrayScanState& array_state, idx_t size,
                               const ArrowType& arrow_type,
                               int64_t nested_offset,
                               const ValidityMask* parent_mask,
                               int64_t parent_offset) {
  auto& array_info = arrow_type.GetTypeInfo<ArrowArrayInfo>();
  auto array_size = array_info.FixedSize();
  auto child_count = array_size * size;
  auto child_offset =
    GetEffectiveOffset(array, parent_offset, chunk_offset, nested_offset) *
    array_size;

  ArrowToDuckDBConversion::SetValidityMask(vector, array, chunk_offset, size,
                                           parent_offset, nested_offset);

  auto& child_vector = ArrayVector::GetChildMutable(vector);
  ArrowToDuckDBConversion::SetValidityMask(
    child_vector, *array.children[0], chunk_offset, child_count, array.offset,
    NumericCast<int64_t>(child_offset));

  auto& array_mask = FlatVector::ValidityMutable(vector);
  if (parent_mask) {
    //! Since this List is owned by a struct we must guarantee their validity
    //! map matches on Null
    array_mask.IntersectWith(*parent_mask, size);
  }

  if (child_count == 0) {
    return;
  }
  NullElementsOfNullArrays(array_mask, array_size, size, child_vector);
  const auto& child_type = array_info.GetChild();
  ArrowToDuckDBConversion::ColumnArrowToDuckDBEncoded(
    child_vector, *array.children[0], chunk_offset, array_state.GetChild(0),
    child_count, child_type, NumericCast<int64_t>(child_offset));
  if (child_type.GetPhysicalType() != ArrowArrayPhysicalType::DEFAULT) {
    child_vector.Flatten();
    NullElementsOfNullArrays(array_mask, array_size, size, child_vector);
  }
}

static void ArrowToDuckDBMapVerify(const Vector& vector, idx_t count) {
  auto valid_check = MapVector::CheckMapValidity(vector, count);
  switch (valid_check) {
    case MapInvalidReason::VALID:
      break;
    case MapInvalidReason::DUPLICATE_KEY: {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Arrow map contains duplicate key, which isn't "
                              "supported by the MAP type"));
    }
    case MapInvalidReason::NULL_KEY: {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                      ERR_MSG("Arrow map contains NULL as map key, which isn't "
                              "supported by the MAP type"));
    }
    default: {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("MapInvalidReason not implemented"));
    }
  }
}

static bool VerifyUtf8(const char* data, idx_t size, Utf8Validation mode,
                       Vector& vector, string_t& out) {
  switch (ValidateOrRepairUtf8(mode, &vector, data, size, out)) {
    case Utf8Checked::VALID:
      return false;
    case Utf8Checked::REPAIRED:
      return true;
    case Utf8Checked::INVALID:
      break;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
    ERR_MSG("Invalid string encoding found in Arrow data: value \"",
            Blob::ToString(string_t(data, UnsafeNumericCast<uint32_t>(size))),
            "\" is not valid UTF8!"));
}

template<typename T>
static bool IsUtf8Run(const char* cdata, const T* offsets, idx_t size) {
  const T begin = offsets[0];
  const T end = offsets[size];
  if (end < begin) {
    return false;
  }
  const auto ascii = irs::utf8_utils::AsciiPrefix(cdata + begin, end - begin);
  if (ascii == static_cast<idx_t>(end - begin)) {
    return true;
  }
  const T first = begin + UnsafeNumericCast<T>(ascii);
  if (!simdutf::validate_utf8(cdata + first, end - first)) {
    return false;
  }
  for (auto offset = std::upper_bound(offsets + 1, offsets + size, first);
       offset < offsets + size; offset++) {
    if (*offset < end &&
        irs::utf8_utils::IsContinuation(static_cast<uint8_t>(cdata[*offset]))) {
      return false;
    }
  }
  return true;
}

template<typename T, typename ROWS>
static void SetVectorString(Vector& vector, idx_t size, char* cdata, T* offsets,
                            const ROWS& rows, bool utf8, Utf8Validation mode) {
  if (utf8 && !ROWS::SELECTED && size > 0 && IsUtf8Run(cdata, offsets, size)) {
    utf8 = false;
  }
  auto strings = FlatVector::GetDataMutable<string_t>(vector);
  const auto& validity = FlatVector::Validity(vector);
  const char* limit =
    ROWS::SELECTED || size == 0 ? cdata : cdata + offsets[size];
  for (idx_t row_idx = 0; row_idx < size; row_idx++) {
    if (!validity.RowIsValid(row_idx)) {
      continue;
    }
    auto source_idx = rows[row_idx];
    auto cptr = cdata + offsets[source_idx];
    auto str_len = offsets[source_idx + 1] - offsets[source_idx];
    if (str_len > std::numeric_limits<uint32_t>::max()) {  // LCOV_EXCL_START
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                      ERR_MSG("Strings over 4GB are not supported"));
    }  // LCOV_EXCL_STOP
    if (utf8 && VerifyUtf8(cptr, str_len, mode, vector, strings[row_idx])) {
      continue;
    }
    MakeString(cptr, str_len, limit, strings[row_idx]);
  }
}

template<typename ROWS>
static void SetVectorStringView(Vector& vector, idx_t size, ArrowArray& array,
                                idx_t current_pos, const ROWS& rows, bool utf8,
                                Utf8Validation mode) {
  auto strings = FlatVector::GetDataMutable<string_t>(vector);
  const auto& validity = FlatVector::Validity(vector);
  auto arrow_string =
    ArrowBufferData<arrow_string_view_t>(array, 1) + current_pos;

  for (idx_t row_idx = 0; row_idx < size; row_idx++) {
    if (!validity.RowIsValid(row_idx)) {
      continue;
    }
    auto& source = arrow_string[rows[row_idx]];
    auto length = UnsafeNumericCast<uint32_t>(source.Length());
    const char* data;
    if (source.IsInline()) {
      // This string is inlined
      //  | Bytes 0-3  | Bytes 4-15                            |
      //  |------------|---------------------------------------|
      //  | length     | data (padded with 0)                  |
      data = source.GetInlineData();
    } else {
      //  This string is not inlined, we have to check a different buffer and
      //  offsets | Bytes 0-3  | Bytes 4-7  | Bytes 8-11 | Bytes 12-15 |
      //  |------------|------------|------------|-------------|
      //  | length     | prefix     | buf. index | offset      |
      auto buffer_index = UnsafeNumericCast<uint32_t>(source.GetBufferIndex());
      int32_t offset = source.GetOffset();
      D_ASSERT(array.n_buffers > 2 + buffer_index);
      data = ArrowBufferData<char>(array, 2 + buffer_index) + offset;
    }
    if (utf8 && VerifyUtf8(data, length, mode, vector, strings[row_idx])) {
      continue;
    }
    MakeString(data, length,
               reinterpret_cast<const char*>(&source) + sizeof(source),
               strings[row_idx]);
  }
}

template<typename ROWS>
static void DirectConversion(Vector& vector, ArrowArray& array, idx_t offset,
                             idx_t size, const ROWS& rows) {
  const auto width = GetTypeIdSize(vector.GetType().InternalType());
  SetDirectData(vector, ArrowBufferData<data_t>(array, 1) + width * offset,
                size, rows);
}

template<typename SRC, typename TGT, typename ROWS, typename OP>
static void ConvertValues(Vector& vector, ArrowArray& array, idx_t offset,
                          idx_t size, const ROWS& rows, OP&& convert) {
  const auto* source = ArrowBufferData<const SRC>(array, 1) + offset;
  auto* target = FlatVector::GetDataMutable<TGT>(vector);
  for (idx_t row = 0; row < size; row++) {
    target[row] = convert(source[rows[row]]);
  }
}

//! For a conversion that not every value can take: a NULL can hide any value
template<typename SRC, typename TGT, typename ROWS, typename OP>
static void ConvertValidValues(Vector& vector, ArrowArray& array, idx_t offset,
                               idx_t size, const ROWS& rows, OP&& convert) {
  const auto& validity = FlatVector::Validity(vector);
  if (validity.CannotHaveNull()) {
    ConvertValues<SRC, TGT>(vector, array, offset, size, rows, convert);
    return;
  }
  const auto* source = ArrowBufferData<const SRC>(array, 1) + offset;
  auto* target = FlatVector::GetDataMutable<TGT>(vector);
  for (idx_t row = 0; row < size; row++) {
    if (validity.RowIsValid(row)) {
      target[row] = convert(source[rows[row]]);
    }
  }
}

static int64_t UnitsPerSecond(ArrowDateTimeType unit) {
  switch (unit) {
    case ArrowDateTimeType::SECONDS:
      return 1;
    case ArrowDateTimeType::MILLISECONDS:
      return Interval::MSECS_PER_SEC;
    case ArrowDateTimeType::MICROSECONDS:
      return Interval::MICROS_PER_SEC;
    case ArrowDateTimeType::NANOSECONDS:
      return Interval::NANOS_PER_SEC;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Unsupported precision for Arrow type"));
  }
}

template<typename TGT, typename ROWS>
static void ConvertTimes(Vector& vector, ArrowArray& array, idx_t offset,
                         idx_t size, const ROWS& rows, int64_t source_units,
                         int64_t target_units) {
  const auto day = source_units * Interval::SECS_PER_DAY;
  if (source_units > target_units) {
    D_ASSERT(source_units / target_units == Interval::NANOS_PER_MICRO);
    ConvertValidValues<int64_t, TGT>(
      vector, array, offset, size, rows, [&](int64_t value) {
        return TGT(Time::CheckInDay(value, day, "Arrow") /
                   Interval::NANOS_PER_MICRO);
      });
    return;
  }
  const auto factor = target_units / source_units;
  const auto convert = [&](int64_t value) {
    return TGT(Time::CheckInDay(value, day, "Arrow") * factor);
  };
  if (source_units <= Interval::MSECS_PER_SEC) {
    ConvertValidValues<int32_t, TGT>(vector, array, offset, size, rows,
                                     convert);
  } else {
    ConvertValidValues<int64_t, TGT>(vector, array, offset, size, rows,
                                     convert);
  }
}

template<typename ROWS>
static void ConvertTimestamps(Vector& vector, ArrowArray& array, idx_t offset,
                              idx_t size, const ROWS& rows,
                              int64_t source_units, int64_t target_units) {
  if (source_units == target_units) {
    DirectConversion(vector, array, offset, size, rows);
    return;
  }
  if (source_units > target_units) {
    ConvertValues<int64_t, timestamp_t>(
      vector, array, offset, size, rows, [](int64_t nanoseconds) {
        return Timestamp::FromEpochNanoSecondsPossiblyInfinite(nanoseconds);
      });
    return;
  }
  const auto factor = target_units / source_units;
  ConvertValidValues<int64_t, timestamp_t>(
    vector, array, offset, size, rows, [&](int64_t value) {
      timestamp_t result;
      if (!Timestamp::TryFromEpochUnits(value, factor, result.value)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
          ERR_MSG("Could not convert TimestampTZ to Microsecond"));
      }
      return result;
    });
}

template<typename ROWS>
static void ConvertIntervals(Vector& vector, ArrowArray& array, idx_t offset,
                             idx_t size, const ROWS& rows,
                             ArrowDateTimeType unit) {
  switch (unit) {
    case ArrowDateTimeType::MONTHS:
      ConvertValues<int32_t, interval_t>(
        vector, array, offset, size, rows,
        [](int32_t months) { return interval_t{months, 0, 0}; });
      return;
    case ArrowDateTimeType::DAYS: {
      struct DayTime {
        int32_t days;
        int32_t milliseconds;
      };
      ConvertValues<DayTime, interval_t>(
        vector, array, offset, size, rows, [](DayTime value) {
          return interval_t{0, value.days,
                            value.milliseconds * Interval::MICROS_PER_MSEC};
        });
      return;
    }
    case ArrowDateTimeType::MONTH_DAY_NANO:
      ConvertValues<ArrowInterval, interval_t>(
        vector, array, offset, size, rows, [](const ArrowInterval& value) {
          return interval_t{value.months, value.days,
                            value.nanoseconds / Interval::NANOS_PER_MICRO};
        });
      return;
    case ArrowDateTimeType::NANOSECONDS:
      ConvertValues<int64_t, interval_t>(
        vector, array, offset, size, rows, [](int64_t nanoseconds) {
          return interval_t{0, 0, nanoseconds / Interval::NANOS_PER_MICRO};
        });
      return;
    default: {
      const auto factor = Interval::MICROS_PER_SEC / UnitsPerSecond(unit);
      ConvertValidValues<int64_t, interval_t>(
        vector, array, offset, size, rows, [&](int64_t value) {
          interval_t result{0, 0, 0};
          if (__builtin_mul_overflow(value, factor, &result.micros)) {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
              ERR_MSG("Could not convert Interval to Microsecond"));
          }
          return result;
        });
    }
  }
}

// Find the index of the first run-end that is strictly greater than the offset.
// count is returned if no such run-end is found.
template<typename RUN_END_TYPE>
static idx_t FindRunIndex(const VectorIterator<RUN_END_TYPE>& run_ends,
                          idx_t count, idx_t offset) {
  // Binary-search within the [0, count) range. For example:
  // [0, 0, 0, 1, 1, 2] encoded as
  // run_ends: [3, 5, 6]:
  // 0, 1, 2 -> 0
  //    3, 4 -> 1
  //       5 -> 2
  // 6, 7 .. -> 3 (3 == count [not found])
  return irs::PartitionIndex(0, count, [&](idx_t run) {
    return static_cast<idx_t>(run_ends[run].GetValue()) <= offset;
  });
}

template<typename RUN_END_TYPE, typename VALUE_TYPE>
static void FlattenRunEnds(Vector& result,
                           ArrowRunEndEncodingState& run_end_encoding,
                           idx_t compressed_size, idx_t scan_offset,
                           idx_t count) {
  auto& runs = *run_end_encoding.run_ends;
  auto& values = *run_end_encoding.values;

  auto run_ends_data = runs.Values<RUN_END_TYPE>();
  auto values_data = values.Values<VALUE_TYPE>();
  auto result_data = FlatVector::ScatterWriter<VALUE_TYPE>(result);
  auto& validity = FlatVector::ValidityMutable(result);

  // According to the arrow spec, the 'run_ends' array is always valid
  // so we will assume this is true and not check the validity map

  // Now construct the result vector from the run_ends and the values

  const bool can_have_null = values_data.CanHaveNull();
  auto run = FindRunIndex(run_ends_data, compressed_size, scan_offset);
  for (idx_t index = 0; index < count && run < compressed_size; ++run) {
    const auto run_end =
      static_cast<idx_t>(run_ends_data[run].GetValueUnsafe()) - scan_offset;
    D_ASSERT(run_end > index);
    // Cap the end so we don't go over size
    const auto end = std::min(run_end, count);
    const auto value_entry = values_data[run];
    if (can_have_null && !value_entry.IsValid()) {
      validity.SetInvalidRange(index, end);
      index = end;
      continue;
    }
    for (auto& value = value_entry.GetValue(); index < end; ++index) {
      result_data[index] = value;
    }
  }
}

template<typename RUN_END_TYPE>
static void FlattenRunEndsSwitch(Vector& result,
                                 ArrowRunEndEncodingState& run_end_encoding,
                                 idx_t compressed_size, idx_t scan_offset,
                                 idx_t size) {
  auto& values = *run_end_encoding.values;
  auto physical_type = values.GetType().InternalType();

  irs::ResolveOr<PrimitiveTypes>(
    physical_type,
    [&]<typename T> IRS_FORCE_INLINE {
      if constexpr (std::is_same_v<T, string_t>) {
        StringVector::AddHeapReference(result, values);
      }
      FlattenRunEnds<RUN_END_TYPE, T>(result, run_end_encoding, compressed_size,
                                      scan_offset, size);
    },
    [&] {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("RunEndEncoded value type '",
                magic_enum::enum_name(physical_type), "' not supported yet"));
    });
}

void ArrowToDuckDBConversion::ColumnArrowToDuckDBRunEndEncoded(
  Vector& vector, const ArrowArray& array, idx_t chunk_offset,
  ArrowArrayScanState& array_state, idx_t size, const ArrowType& arrow_type,
  int64_t nested_offset, ValidityMask* parent_mask, uint64_t parent_offset) {
  // Scan the 'run_ends' array
  D_ASSERT(array.n_children == 2);
  auto& run_ends_array = *array.children[0];
  auto& values_array = *array.children[1];

  auto& struct_info = arrow_type.GetTypeInfo<ArrowStructInfo>();
  auto& run_ends_type = struct_info.GetChild(0);
  auto& values_type = struct_info.GetChild(1);
  D_ASSERT(vector.GetType() == values_type.GetDuckType());

  if (vector.GetBufferRef()) {
    vector.BufferMutable().AddAuxiliaryData(
      std::make_unique<ArrowAuxiliaryData>(array_state.owned_data));
  }

  D_ASSERT(run_ends_array.length == values_array.length);
  auto compressed_size = NumericCast<idx_t>(run_ends_array.length);
  // Create a vector for the run ends and the values
  auto& run_end_encoding = array_state.RunEndEncoding();
  if (!run_end_encoding.run_ends) {
    // The run ends and values have not been scanned yet for this array
    D_ASSERT(!run_end_encoding.values);
    run_end_encoding.run_ends =
      std::make_unique<Vector>(run_ends_type.GetDuckType(), compressed_size);
    run_end_encoding.values =
      std::make_unique<Vector>(values_type.GetDuckType(), compressed_size);

    ArrowToDuckDBConversion::ColumnArrowToDuckDB(
      *run_end_encoding.run_ends, run_ends_array, 0, array_state,
      compressed_size, run_ends_type);
    auto& values = *run_end_encoding.values;
    ArrowToDuckDBConversion::SetValidityMask(values, values_array, 0,
                                             compressed_size, 0, -1);
    ArrowToDuckDBConversion::ColumnArrowToDuckDB(
      values, values_array, 0, array_state, compressed_size, values_type);
  }

  idx_t scan_offset = GetEffectiveOffset(
    array, NumericCast<int64_t>(parent_offset), chunk_offset, nested_offset);
  auto physical_type = run_ends_type.GetDuckType().InternalType();
  irs::ResolveOr<PhysicalTypeAxis<int16_t, int32_t, int64_t>>(
    physical_type,
    [&]<typename T> IRS_FORCE_INLINE {
      FlattenRunEndsSwitch<T>(vector, run_end_encoding, compressed_size,
                              scan_offset, size);
    },
    [&] {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Type '", magic_enum::enum_name(physical_type),
                              "' not implemented for RunEndEncoding"));
    });
}
template<typename TGT, typename SRC>
TGT DecimalValue(SRC value) {
  if constexpr (std::is_same_v<SRC, TGT>) {
    return value;
  } else if constexpr (std::is_same_v<SRC, hugeint_t>) {
    const auto low = static_cast<int64_t>(value.lower);
    D_ASSERT(value.upper == (low >> 63));
    return DecimalValue<TGT>(low);
  } else if constexpr (std::is_same_v<TGT, hugeint_t>) {
    return hugeint_t(static_cast<int64_t>(value));
  } else {
    D_ASSERT(value >= NumericLimits<TGT>::Minimum() &&
             value <= NumericLimits<TGT>::Maximum());
    return static_cast<TGT>(value);
  }
}

template<typename SRC, typename ROWS>
static void ConvertDecimals(Vector& vector, ArrowArray& array, idx_t offset,
                            idx_t size, const ROWS& rows) {
  irs::ResolveOr<DecimalTypes>(
    vector.GetType().InternalType(),
    [&]<typename T> IRS_FORCE_INLINE {
      if constexpr (sizeof(SRC) == sizeof(T)) {
        DirectConversion(vector, array, offset, size, rows);
      } else {
        ConvertValidValues<SRC, T>(
          vector, array, offset, size, rows,
          [](SRC value) { return DecimalValue<T>(value); });
      }
    },
    [&] {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unsupported physical type for Decimal: ",
                magic_enum::enum_name(vector.GetType().InternalType())));
    });
}

template<typename ROWS>
static bool ColumnArrowToDuckDBFlat(Vector& vector, ArrowArray& array,
                                    idx_t chunk_offset, idx_t size,
                                    const ArrowType& arrow_type,
                                    int64_t nested_offset,
                                    uint64_t parent_offset, const ROWS& rows,
                                    Utf8Validation utf8_validation) {
  const auto offset = GetEffectiveOffset(
    array, NumericCast<int64_t>(parent_offset), chunk_offset, nested_offset);
  const auto unit = [&] {
    return arrow_type.GetTypeInfo<ArrowDateTimeInfo>().GetDateTimeType();
  };
  switch (vector.GetType().id()) {
    case LogicalTypeId::SQLNULL:
      ConstantVector::SetNull(vector, count_t(size));
      break;
    case LogicalTypeId::BOOLEAN: {
      if (arrow_type.GetStorage() == ArrowStorage::BOOLEAN_BYTES) {
        ConvertValues<int8_t, bool>(vector, array, offset, size, rows,
                                    [](int8_t value) { return value != 0; });
        break;
      }
      auto* target = FlatVector::GetDataMutable<uint8_t>(vector);
      const auto* bits = ArrowBufferData<const uint8_t>(array, 1);
      if constexpr (ROWS::SELECTED) {
        for (idx_t row = 0; row < size; row++) {
          const auto bit = offset + rows[row];
          target[row] = (bits[bit / 8] >> (bit % 8)) & 1;
        }
      } else {
        bitpacking::UnpackValues<uint8_t>(bits + offset / 8, offset % 8, target,
                                          size, 1);
      }
      break;
    }
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIME_TZ:
      DirectConversion(vector, array, offset, size, rows);
      break;
    case LogicalTypeId::UUID:
      ConvertValues<hugeint_t, hugeint_t>(
        vector, array, offset, size, rows, [](const hugeint_t& value) {
          return BaseUUID::FromBlob(const_data_ptr_cast(&value));
        });
      break;
    case LogicalTypeId::BLOB:
    case LogicalTypeId::BIT:
    case LogicalTypeId::BIGNUM:
    case LogicalTypeId::VARCHAR: {
      const auto& string_info = arrow_type.GetTypeInfo<ArrowStringInfo>();
      const auto utf8 = vector.GetType().id() == LogicalTypeId::VARCHAR;
      switch (string_info.GetSizeType()) {
        case ArrowVariableSizeType::SUPER_SIZE:
          SetVectorString(vector, size, ArrowBufferData<char>(array, 2),
                          ArrowBufferData<uint64_t>(array, 1) + offset, rows,
                          utf8, utf8_validation);
          break;
        case ArrowVariableSizeType::NORMAL:
          SetVectorString(vector, size, ArrowBufferData<char>(array, 2),
                          ArrowBufferData<uint32_t>(array, 1) + offset, rows,
                          utf8, utf8_validation);
          break;
        case ArrowVariableSizeType::VIEW:
          SetVectorStringView(vector, size, array, offset, rows, utf8,
                              utf8_validation);
          break;
        case ArrowVariableSizeType::FIXED_SIZE: {
          const auto width = string_info.FixedSize();
          const auto* source =
            ArrowBufferData<const char>(array, 1) + offset * width;
          const auto* limit = ROWS::SELECTED ? source : source + size * width;
          auto* target = FlatVector::GetDataMutable<string_t>(vector);
          const auto& validity = FlatVector::Validity(vector);
          for (idx_t row = 0; row < size; row++) {
            if (validity.RowIsValid(row)) {
              MakeString(source + rows[row] * width, width, limit, target[row]);
            }
          }
          break;
        }
      }
      break;
    }
    case LogicalTypeId::DATE:
      switch (unit()) {
        case ArrowDateTimeType::DAYS:
          DirectConversion(vector, array, offset, size, rows);
          break;
        case ArrowDateTimeType::MILLISECONDS:
          ConvertValues<int64_t, date_t>(
            vector, array, offset, size, rows, [](int64_t milliseconds) {
              constexpr int64_t DAY =
                Interval::MSECS_PER_SEC * Interval::SECS_PER_DAY;
              return date_t(static_cast<int32_t>(milliseconds / DAY));
            });
          break;
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                          ERR_MSG("Unsupported precision for Date Type "));
      }
      break;
    case LogicalTypeId::TIME:
      ConvertTimes<dtime_t>(vector, array, offset, size, rows,
                            UnitsPerSecond(unit()), Interval::MICROS_PER_SEC);
      break;
    case LogicalTypeId::TIME_NS:
      ConvertTimes<dtime_ns_t>(vector, array, offset, size, rows,
                               UnitsPerSecond(unit()), Interval::NANOS_PER_SEC);
      break;
    case LogicalTypeId::TIMESTAMP_TZ:
      ConvertTimestamps(vector, array, offset, size, rows,
                        UnitsPerSecond(unit()), Interval::MICROS_PER_SEC);
      break;
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      ConvertTimestamps(vector, array, offset, size, rows,
                        UnitsPerSecond(unit()), Interval::NANOS_PER_SEC);
      break;
    case LogicalTypeId::INTERVAL:
      ConvertIntervals(vector, array, offset, size, rows, unit());
      break;
    case LogicalTypeId::DECIMAL:
      switch (arrow_type.GetTypeInfo<ArrowDecimalInfo>().GetBitWidth()) {
        case DecimalBitWidth::DECIMAL_32:
          ConvertDecimals<int32_t>(vector, array, offset, size, rows);
          break;
        case DecimalBitWidth::DECIMAL_64:
          ConvertDecimals<int64_t>(vector, array, offset, size, rows);
          break;
        case DecimalBitWidth::DECIMAL_128:
          ConvertDecimals<hugeint_t>(vector, array, offset, size, rows);
          break;
        default:
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("Unsupported precision for Arrow Decimal Type."));
      }
      break;
    default:
      return false;
  }
  return true;
}

static void ArrowChildToDuckDB(Vector& child, ArrowArray& array,
                               idx_t child_idx, idx_t chunk_offset,
                               ArrowArrayScanState& array_state, idx_t size,
                               const ArrowType& child_type,
                               int64_t nested_offset, uint64_t array_offset,
                               ValidityMask& parent_mask) {
  auto& child_array = *array.children[child_idx];
  const auto layout = child_type.GetPhysicalType();
  const auto parent_offset = NumericCast<uint64_t>(array.offset) + array_offset;
  if (nested_offset != -1) {
    nested_offset += array.offset;
  }
  const auto set_nulls_of_parent = [&] {
    FlatVector::ValidityMutable(child).IntersectWith(parent_mask, size);
  };
  ArrowToDuckDBConversion::SetValidityMask(
    child, child_array, chunk_offset, size, NumericCast<int64_t>(parent_offset),
    nested_offset);
  if (layout == ArrowArrayPhysicalType::DEFAULT) {
    set_nulls_of_parent();
  }
  ArrowToDuckDBConversion::ColumnArrowToDuckDBEncoded(
    child, child_array, chunk_offset, array_state.GetChild(child_idx), size,
    child_type, nested_offset, &parent_mask, parent_offset);
  if (layout == ArrowArrayPhysicalType::RUN_END_ENCODED) {
    set_nulls_of_parent();
  }
}

static void ArrowToDuckDBStruct(Vector& vector, ArrowArray& array,
                                idx_t chunk_offset,
                                ArrowArrayScanState& array_state, idx_t size,
                                const ArrowType& arrow_type,
                                int64_t nested_offset, uint64_t parent_offset) {
  auto& struct_info = arrow_type.GetTypeInfo<ArrowStructInfo>();
  auto& children = StructVector::GetEntries(vector);
  auto& validity = FlatVector::ValidityMutable(vector);
  for (idx_t i = 0; i < NumericCast<idx_t>(array.n_children); i++) {
    ArrowChildToDuckDB(children[i], array, i, chunk_offset, array_state, size,
                       struct_info.GetChild(i), nested_offset, parent_offset,
                       validity);
  }
}

static void DenseMemberToDuckDB(Vector& member, ArrowArray& array,
                                ArrowArrayScanState& array_state,
                                const ArrowType& type, const int32_t* offsets,
                                const ValidityMask& member_rows, idx_t size) {
  auto first = std::numeric_limits<int32_t>::max();
  int32_t last = -1;
  for (idx_t row = 0; row < size; ++row) {
    if (member_rows.RowIsValid(row)) {
      first = std::min(first, offsets[row]);
      last = std::max(last, offsets[row]);
    }
  }
  if (last < 0) {
    ConstantVector::SetNull(member, count_t(size));
    return;
  }
  if (first < 0 || last >= array.length) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Arrow union offset out of range: ", first < 0 ? first : last));
  }
  const auto count = static_cast<idx_t>(last - first) + 1;
  Vector values(member.GetType(), std::max<idx_t>(count, STANDARD_VECTOR_SIZE));
  ArrowToDuckDBConversion::SetValidityMask(values, array, 0, count, 0, first);
  ArrowToDuckDBConversion::ColumnArrowToDuckDBEncoded(
    values, array, 0, array_state, count, type, first);
  FlatVector::SetSize(values, count);
  SelectionVector chosen(size);
  for (idx_t row = 0; row < size; ++row) {
    chosen.set_index(row, member_rows.RowIsValid(row)
                            ? static_cast<idx_t>(offsets[row] - first)
                            : 0);
  }
  member.Slice(values, chosen, size);
}

static void ArrowToDuckDBUnion(Vector& vector, ArrowArray& array,
                               idx_t chunk_offset,
                               ArrowArrayScanState& array_state, idx_t size,
                               const ArrowType& arrow_type,
                               int64_t nested_offset, uint64_t parent_offset) {
  const auto& info = arrow_type.GetTypeInfo<ArrowUnionInfo>();
  const bool is_dense = info.IsDense();
  const auto offset = GetEffectiveOffset(
    array, NumericCast<int64_t>(parent_offset), chunk_offset, nested_offset);
  const idx_t first_buffer = array.n_buffers == (is_dense ? 2 : 1) ? 0 : 1;
  const auto* const type_ids =
    ArrowBufferData<int8_t>(array, first_buffer) + offset;
  const auto* const offsets =
    is_dense ? ArrowBufferData<int32_t>(array, first_buffer + 1) + offset
             : nullptr;
  auto& tags = UnionVector::GetTags(vector);
  auto* const tag = FlatVector::GetDataMutable<union_tag_t>(tags);
  for (idx_t row = 0; row < size; ++row) {
    tag[row] = info.MemberOf(type_ids[row]);
    if (tag[row] == ArrowUnionInfo::NO_MEMBER) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Arrow union tag out of range: ",
                              static_cast<int>(type_ids[row])));
    }
  }
  auto& tag_validity = FlatVector::ValidityMutable(tags);
  auto& union_validity = FlatVector::ValidityMutable(vector);
  ValidityMask member_rows(size);
  member_rows.EnsureWritable();
  auto* const member_words = member_rows.GetData();
  for (idx_t i = 0; i < info.ChildCount(); ++i) {
    std::fill_n(member_words, ValidityMask::EntryCount(size), validity_t{0});
    for (idx_t row = 0; row < size; ++row) {
      const bool of_member = tag[row] == i && union_validity.RowIsValid(row);
      member_words[row / ValidityMask::BITS_PER_VALUE] |=
        validity_t{of_member} << (row % ValidityMask::BITS_PER_VALUE);
    }
    auto& member = UnionVector::GetMember(vector, i);
    if (is_dense) {
      DenseMemberToDuckDB(member, *array.children[i], array_state.GetChild(i),
                          info.GetChild(i), offsets, member_rows, size);
      if (!arrow_type.GetShapes()) {
        member.Flatten();
        FlatVector::ValidityMutable(member).Combine(
          ValidityMask{member_rows, size}, size);
      }
    } else {
      ArrowChildToDuckDB(member, array, i, chunk_offset, array_state, size,
                         info.GetChild(i), nested_offset, parent_offset,
                         member_rows);
    }
    const auto member_validity = member.Validity();
    for (idx_t row = 0; row < size; ++row) {
      if (tag[row] == i && !member_validity.IsValid(row)) {
        union_validity.SetInvalid(row);
        tag_validity.SetInvalid(row);
      }
    }
  }
}

static const GeoArrowStorage* StoredShapes(const Vector& vector,
                                           const ArrowType& arrow_type) {
  return GeoType::IsGeo(vector.GetType()) ? arrow_type.GetShapes() : nullptr;
}

void ArrowToDuckDBConversion::ColumnArrowToDuckDB(
  Vector& vector, ArrowArray& array, idx_t chunk_offset,
  ArrowArrayScanState& array_state, idx_t size, const ArrowType& arrow_type,
  int64_t nested_offset, ValidityMask* parent_mask, uint64_t parent_offset) {
  D_ASSERT(!array.dictionary);
  if (const auto* const shapes = StoredShapes(vector, arrow_type)) {
    Vector storage(shapes->type, std::max<idx_t>(size, STANDARD_VECTOR_SIZE));
    FlatVector::CopyValidity(storage, vector, size);
    ColumnArrowToDuckDB(storage, array, chunk_offset, array_state, size,
                        arrow_type, nested_offset, parent_mask, parent_offset);
    FlatVector::SetSize(storage, size);
    shapes->ToShapes(storage, size, vector);
    return;
  }
  switch (vector.GetType().id()) {
    case LogicalTypeId::LIST: {
      ArrowToDuckDBList(vector, array, chunk_offset, array_state, size,
                        arrow_type, nested_offset, parent_mask,
                        NumericCast<int64_t>(parent_offset));
      break;
    }
    case LogicalTypeId::ARRAY: {
      ArrowToDuckDBArray(vector, array, chunk_offset, array_state, size,
                         arrow_type, nested_offset, parent_mask,
                         NumericCast<int64_t>(parent_offset));
      break;
    }
    case LogicalTypeId::MAP: {
      ArrowToDuckDBList(vector, array, chunk_offset, array_state, size,
                        arrow_type, nested_offset, parent_mask,
                        NumericCast<int64_t>(parent_offset));
      ArrowToDuckDBMapVerify(vector, size);
      break;
    }
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE: {
      ArrowToDuckDBStruct(vector, array, chunk_offset, array_state, size,
                          arrow_type, nested_offset, parent_offset);
      break;
    }
    case LogicalTypeId::VARIANT: {
      // The size of a nested child isn't bounded by STANDARD_VECTOR_SIZE
      Vector storage(ArrowVariant::StorageType(),
                     std::max<idx_t>(size, STANDARD_VECTOR_SIZE));
      FlatVector::CopyValidity(storage, vector, size);
      ArrowToDuckDBStruct(storage, array, chunk_offset, array_state, size,
                          arrow_type, nested_offset, parent_offset);
      ArrowVariant::FromStorage(storage, arrow_type.GetStorage(), size, vector);
      return;
    }
    case LogicalTypeId::UNION:
      ArrowToDuckDBUnion(vector, array, chunk_offset, array_state, size,
                         arrow_type, nested_offset, parent_offset);
      break;
    default:
      if (!ColumnArrowToDuckDBFlat(
            vector, array, chunk_offset, size, arrow_type, nested_offset,
            parent_offset, ArrowSliceRows(), array_state.utf8_validation)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Unsupported type for arrow conversion: ",
                                vector.GetType().ToString()));
      }
  }
  if (vector.GetBufferRef()) {
    vector.BufferMutable().AddAuxiliaryData(
      std::make_unique<ArrowAuxiliaryData>(array_state.owned_data));
  }
}

//! The types that the indices of a dictionary can have
using DictionaryIndexTypes =
  irs::TypeAxis<LogicalTypeEntry<LogicalTypeId::UTINYINT, uint8_t>,
                LogicalTypeEntry<LogicalTypeId::TINYINT, int8_t>,
                LogicalTypeEntry<LogicalTypeId::USMALLINT, uint16_t>,
                LogicalTypeEntry<LogicalTypeId::SMALLINT, int16_t>,
                LogicalTypeEntry<LogicalTypeId::UINTEGER, uint32_t>,
                LogicalTypeEntry<LogicalTypeId::INTEGER, int32_t>,
                LogicalTypeEntry<LogicalTypeId::UBIGINT, uint64_t>,
                LogicalTypeEntry<LogicalTypeId::BIGINT, int64_t>>;

//! A NULL points to the last element
static void SetSelectionVector(SelectionVector& sel, const_data_ptr_t indices_p,
                               const LogicalType& index_type, idx_t size,
                               const ValidityMask& mask,
                               idx_t last_element_pos) {
  sel.Initialize(size);
  irs::ResolveOr<DictionaryIndexTypes>(
    index_type.id(),
    [&]<typename T> IRS_FORCE_INLINE {
      const std::span indices{reinterpret_cast<const T*>(indices_p), size};
      const auto too_large = [](T index) {
        return static_cast<uint64_t>(index) > std::numeric_limits<sel_t>::max();
      };
      const bool has_null = mask.CanHaveNull();
      if (last_element_pos > std::numeric_limits<sel_t>::max() &&
          (has_null || absl::c_any_of(indices, too_large))) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
          ERR_MSG("Only indices that fit on an uint32 are supported"));
      }
      if (has_null) {
        for (idx_t row = 0; row < size; row++) {
          sel.set_index(row, mask.RowIsValid(row)
                               ? UnsafeNumericCast<idx_t>(indices[row])
                               : last_element_pos);
        }
        return;
      }
      for (idx_t row = 0; row < size; row++) {
        sel.set_index(row, UnsafeNumericCast<idx_t>(indices[row]));
      }
    },
    [&] {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("(Arrow) Unsupported type for selection vectors ",
                              index_type.ToString()));
    });
}

void ArrowToDuckDBConversion::ColumnArrowToDuckDBEncoded(
  Vector& vector, ArrowArray& array, idx_t chunk_offset,
  ArrowArrayScanState& array_state, idx_t size, const ArrowType& arrow_type,
  int64_t nested_offset, ValidityMask* parent_mask, uint64_t parent_offset) {
  switch (arrow_type.GetPhysicalType()) {
    case ArrowArrayPhysicalType::DICTIONARY_ENCODED:
      return ColumnArrowToDuckDBDictionary(
        vector, array, chunk_offset, array_state, size, arrow_type,
        nested_offset, parent_mask, parent_offset);
    case ArrowArrayPhysicalType::RUN_END_ENCODED:
      return ColumnArrowToDuckDBRunEndEncoded(
        vector, array, chunk_offset, array_state, size, arrow_type,
        nested_offset, parent_mask, parent_offset);
    case ArrowArrayPhysicalType::DEFAULT:
      return ColumnArrowToDuckDB(vector, array, chunk_offset, array_state, size,
                                 arrow_type, nested_offset, parent_mask,
                                 parent_offset);
  }
}

void ArrowToDuckDBConversion::ColumnArrowToDuckDBDictionary(
  Vector& vector, ArrowArray& array, idx_t chunk_offset,
  ArrowArrayScanState& array_state, idx_t size, const ArrowType& arrow_type,
  int64_t nested_offset, const ValidityMask* parent_mask,
  uint64_t parent_offset) {
  if (vector.GetBufferRef()) {
    vector.BufferMutable().AddAuxiliaryData(
      std::make_unique<ArrowAuxiliaryData>(array_state.owned_data));
  }
  D_ASSERT(arrow_type.HasDictionary());
  if (array_state.CacheOutdated(array.dictionary)) {
    //! We need to set the dictionary data for this column
    //! Allocate one extra entry beyond dictionary length for the NULL sentinel.
    //! SetSelectionVector points NULL indices at last_element_pos (=
    //! dictionary->length), so the buffer must be large enough and that entry
    //! must be marked invalid.
    auto dict_length = NumericCast<idx_t>(array.dictionary->length);
    auto base_vector =
      std::make_unique<Vector>(vector.GetType(), dict_length + 1);
    ArrowToDuckDBConversion::SetValidityMask(*base_vector, *array.dictionary, 0,
                                             dict_length, 0, 0);
    FlatVector::ValidityMutable(*base_vector).SetInvalid(dict_length);
    ColumnArrowToDuckDBEncoded(*base_vector, *array.dictionary, 0, array_state,
                               dict_length, arrow_type.GetDictionary());
    // the dictionary buffer holds dict_length entries plus one trailing NULL
    // sentinel slot. the inner ColumnArrowToDuckDB call may have replaced the
    // buffer via FlatVector::SetData (e.g. DirectConversion's zero-copy path),
    // shrinking capacity from dict_length+1 to dict_length. Re-extend before
    // sizing so the sentinel slot stays in bounds.
    base_vector->Reserve(dict_length + 1);
    FlatVector::SetSize(*base_vector, count_t(dict_length + 1));
    array_state.AddDictionary(std::move(base_vector), array.dictionary);
  }
  const auto offset_type = arrow_type.GetDuckType();
  const auto offset = GetEffectiveOffset(
    array, NumericCast<int64_t>(parent_offset), chunk_offset, nested_offset);
  auto* indices = ArrowBufferData<data_t>(array, 1) +
                  GetTypeIdSize(offset_type.InternalType()) * offset;
  ValidityMask indices_validity(size);
  CopyArrowValidity(indices_validity, array, offset, size);
  if (parent_mask) {
    indices_validity.IntersectWith(*parent_mask, size);
  }
  SelectionVector sel;
  SetSelectionVector(sel, indices, offset_type, size, indices_validity,
                     NumericCast<idx_t>(array.dictionary->length));
  vector.Slice(array_state.GetDictionary(), sel, size);
  vector.Verify();
}

static bool IsStoredNested(const Vector& vector, const ArrowType& arrow_type) {
  const auto* const shapes = StoredShapes(vector, arrow_type);
  return (shapes ? shapes->type : vector.GetType()).IsNested();
}

static bool GatherRows(Vector& vector, ArrowArray& array, idx_t chunk_offset,
                       int64_t parent_offset,
                       const ArrowArrayScanState& array_state,
                       const SelectionVector& rows, idx_t count,
                       const ArrowType& arrow_type) {
  if (const auto* const shapes = StoredShapes(vector, arrow_type)) {
    Vector storage(shapes->type, std::max<idx_t>(count, STANDARD_VECTOR_SIZE));
    if (!GatherRows(storage, array, chunk_offset, parent_offset, array_state,
                    rows, count, arrow_type)) {
      return false;
    }
    FlatVector::SetSize(storage, count);
    shapes->ToShapes(storage, count, vector);
    return true;
  }
  const ArrowSelectedRows selected{rows};
  SetValidityRows(vector, array, chunk_offset, count, parent_offset, -1,
                  selected);
  if (!ColumnArrowToDuckDBFlat(vector, array, chunk_offset, count, arrow_type,
                               -1, NumericCast<uint64_t>(parent_offset),
                               selected, array_state.utf8_validation)) {
    return false;
  }
  if (vector.GetBufferRef()) {
    vector.BufferMutable().AddAuxiliaryData(
      std::make_unique<ArrowAuxiliaryData>(array_state.owned_data));
  }
  return true;
}

template<typename T>
static void GatherDictionaryIndices(const_data_ptr_t indices_p,
                                    const SelectionVector& rows, idx_t count,
                                    idx_t dictionary_length, ValidityMask& mask,
                                    SelectionVector& positions) {
  auto indices = reinterpret_cast<const T*>(indices_p);
  for (idx_t i = 0; i < count; i++) {
    if (!mask.RowIsValid(i)) {
      positions.set_index(i, 0);
      continue;
    }
    const auto index = indices[rows.get_index(i)];
    bool negative = false;
    if constexpr (std::is_signed_v<T>) {
      negative = index < 0;
    }
    if (negative || static_cast<uint64_t>(index) >= dictionary_length) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                      ERR_MSG("Arrow dictionary index ", index,
                              " is out of range for a dictionary of ",
                              dictionary_length, " values"));
    }
    positions.set_index(i, static_cast<idx_t>(index));
  }
}

static bool GatherDictionaryRows(Vector& vector, ArrowArray& array,
                                 idx_t chunk_offset, int64_t parent_offset,
                                 ArrowArrayScanState& array_state,
                                 const SelectionVector& rows, idx_t count,
                                 const ArrowType& arrow_type) {
  auto& dictionary_type = arrow_type.GetDictionary();
  auto& dictionary = *array.dictionary;
  const auto dictionary_length = NumericCast<idx_t>(dictionary.length);
  if (!array_state.CacheOutdated(array.dictionary) || dictionary_length == 0 ||
      dictionary_type.GetPhysicalType() != ArrowArrayPhysicalType::DEFAULT ||
      IsStoredNested(vector, dictionary_type)) {
    return false;
  }
  if (array_state.gathered_dictionary.get() != array.dictionary) {
    array_state.gathered_dictionary = array.dictionary;
    array_state.gathered_rows = 0;
  }
  array_state.gathered_rows += count;
  if (array_state.gathered_rows >= dictionary_length) {
    return false;
  }
  ValidityMask index_validity(count);
  const auto offset = GetEffectiveOffset(array, parent_offset, chunk_offset);
  if (HasValidityBitmap(array)) {
    const auto bits = ArrowBufferData<uint8_t>(array, 0);
    for (idx_t i = 0; i < count; i++) {
      const auto bit = offset + rows.get_index(i);
      if (!(bits[bit / 8] & (1 << (bit % 8)))) {
        index_validity.SetInvalid(i);
      }
    }
  }
  const auto offset_type = arrow_type.GetDuckType();
  const auto indices = ArrowBufferData<data_t>(array, 1) +
                       GetTypeIdSize(offset_type.InternalType()) * offset;
  SelectionVector positions(count);
  const bool gathered = irs::ResolveOr<DictionaryIndexTypes>(
    offset_type.id(),
    [&]<typename T> IRS_FORCE_INLINE {
      GatherDictionaryIndices<T>(indices, rows, count, dictionary_length,
                                 index_validity, positions);
      return true;
    },
    [] { return false; });
  if (!gathered) {
    return false;
  }
  if (!GatherRows(vector, dictionary, 0, 0, array_state, positions, count,
                  dictionary_type)) {
    return false;
  }
  FlatVector::ValidityMutable(vector).IntersectWith(index_validity, count);
  return true;
}

static void ArrowRowNumbers(const ArrowScanLocalState& scan_state,
                            Vector& vector,
                            optional_ptr<const SelectionVector> rows,
                            idx_t count) {
  auto first =
    NumericCast<int64_t>(scan_state.row_number + scan_state.chunk_offset);
  auto numbers = FlatVector::Writer<int64_t>(vector, count);
  for (idx_t row = 0; row < count; row++) {
    numbers.WriteValue(first +
                       static_cast<int64_t>(rows ? rows->get_index(row) : row));
  }
}

static void ArrowColumnToDuckDB(ArrowScanLocalState& scan_state,
                                const arrow_column_map_t& arrow_convert_data,
                                idx_t col_idx, idx_t arrow_array_idx,
                                Vector& vector, idx_t size,
                                optional_ptr<const SelectionVector> rows,
                                idx_t count) {
  auto& parent_array = scan_state.chunk->arrow_array;
  auto& array = *parent_array.children[arrow_array_idx];
  if (!array.release) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("arrow_scan: released array passed"));
  }
  if (array.length < parent_array.offset + parent_array.length) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("arrow_scan: array length mismatch"));
  }

  D_ASSERT(arrow_convert_data.find(col_idx) != arrow_convert_data.end());
  auto& arrow_type = *arrow_convert_data.at(col_idx);
  auto& array_state = scan_state.GetState(col_idx);

  // Make sure this Vector keeps the Arrow chunk alive in case we can zero-copy
  // the data
  if (!array_state.owned_data) {
    array_state.owned_data = scan_state.chunk;
  }
  auto array_physical_type = arrow_type.GetPhysicalType();
  if (rows && array_physical_type == ArrowArrayPhysicalType::DEFAULT &&
      !IsStoredNested(vector, arrow_type) &&
      GatherRows(vector, array, scan_state.chunk_offset, parent_array.offset,
                 array_state, *rows, count, arrow_type)) {
    FlatVector::SetSize(vector, count);
    return;
  }

  if (rows &&
      array_physical_type == ArrowArrayPhysicalType::DICTIONARY_ENCODED &&
      GatherDictionaryRows(vector, array, scan_state.chunk_offset,
                           parent_array.offset, array_state, *rows, count,
                           arrow_type)) {
    FlatVector::SetSize(vector, count);
    return;
  }
  if (array_physical_type == ArrowArrayPhysicalType::DEFAULT) {
    ArrowToDuckDBConversion::SetValidityMask(
      vector, array, scan_state.chunk_offset, size, parent_array.offset, -1);
  }
  ArrowToDuckDBConversion::ColumnArrowToDuckDBEncoded(
    vector, array, scan_state.chunk_offset, array_state, size, arrow_type, -1,
    nullptr, NumericCast<uint64_t>(parent_array.offset));
  FlatVector::SetSize(vector, size);
  if (rows) {
    vector.Slice(*rows, count);
  }
}

void ArrowTableFunction::ArrowToDuckDB(
  ArrowScanLocalState& scan_state, const arrow_column_map_t& arrow_convert_data,
  DataChunk& output, bool arrow_scan_is_projected, idx_t rowid_column_index) {
  idx_t projected_idx = 0;
  for (idx_t idx = 0; idx < output.ColumnCount(); idx++) {
    auto col_idx =
      scan_state.column_ids.empty() ? idx : scan_state.column_ids[idx];
    if (rowid_column_index == COLUMN_IDENTIFIER_ROW_ID &&
        IsVirtualColumn(col_idx)) {
      if (col_idx == COLUMN_IDENTIFIER_ROW_NUMBER) {
        ArrowRowNumbers(scan_state, output.data[idx], nullptr, output.size());
      }
      continue;
    }

    // If projection was not pushed down into the arrow scanner, but projection
    // pushdown is enabled on the table function, we need to use original column
    // ids here.
    auto arrow_array_idx = arrow_scan_is_projected ? projected_idx++ : col_idx;

    if (rowid_column_index != COLUMN_IDENTIFIER_ROW_ID) {
      if (col_idx == COLUMN_IDENTIFIER_ROW_ID) {
        arrow_array_idx = rowid_column_index;
      } else if (col_idx >= rowid_column_index) {
        // Since the rowid column is skipped when the table is bound (its not a
        // named column), we need to shift references forward in the Arrow array
        // by one to match the alignment that DuckDB believes the Arrow array is
        // in.
        col_idx += 1;
        arrow_array_idx += 1;
      }
    }
    ArrowColumnToDuckDB(scan_state, arrow_convert_data, col_idx,
                        arrow_array_idx, output.data[idx], output.size(),
                        nullptr, output.size());
  }
}

static void ArrowScanColumnToDuckDB(
  ArrowScanLocalState& scan_state, const arrow_column_map_t& arrow_convert_data,
  DataChunk& output, idx_t idx, idx_t size,
  optional_ptr<const SelectionVector> rows, idx_t count) {
  auto col_idx = scan_state.column_ids[idx];
  if (IsVirtualColumn(col_idx)) {
    if (col_idx == COLUMN_IDENTIFIER_ROW_NUMBER) {
      ArrowRowNumbers(scan_state, output.data[idx], rows, count);
    }
    return;
  }
  auto entry = scan_state.column_expressions.find(idx);
  if (entry == scan_state.column_expressions.end()) {
    ArrowColumnToDuckDB(scan_state, arrow_convert_data, col_idx,
                        scan_state.arrow_columns[idx], output.data[idx], size,
                        rows, count);
    return;
  }
  auto& expression = entry->second;
  expression.input.Reset();
  for (idx_t i = 0; i < expression.input.ColumnCount(); i++) {
    ArrowColumnToDuckDB(scan_state, arrow_convert_data,
                        scan_state.column_ids[idx + i],
                        scan_state.arrow_columns[idx + i],
                        expression.input.data[i], size, rows, count);
  }
  expression.input.SetChildCardinality(count);
  expression.executor->ExecuteExpression(expression.input, output.data[idx]);
}

idx_t ArrowTableFunction::ArrowToDuckDBFiltered(
  ArrowScanLocalState& scan_state, const arrow_column_map_t& arrow_convert_data,
  DataChunk& output, idx_t size, optional_ptr<const SelectionVector> rows,
  idx_t count) {
  idx_t composed = 0;
  const auto source = [&](const SelectionVector* kept,
                          idx_t n) -> optional_ptr<const SelectionVector> {
    if (!kept) {
      return rows;
    }
    if (!rows) {
      return kept;
    }
    if (composed == scan_state.filter_rows.size()) {
      scan_state.filter_rows.emplace_back(STANDARD_VECTOR_SIZE);
    }
    auto& target = scan_state.filter_rows[composed++];
    for (idx_t i = 0; i < n; i++) {
      target.set_index(i, rows->get_index(kept->get_index(i)));
    }
    return &target;
  };
  auto& filters = scan_state.scan_filters;
  const auto approved = filters.Scan(
    output, count, [&](idx_t column, const SelectionVector* kept, idx_t n) {
      ArrowScanColumnToDuckDB(scan_state, arrow_convert_data, output, column,
                              size, source(kept, n), n);
    });
  if (approved == 0) {
    return 0;
  }
  const auto remaining =
    source(approved < count ? &filters.Rows() : nullptr, approved);
  for (idx_t idx = 0; idx < output.ColumnCount(); idx++) {
    if (!scan_state.filtered_columns[idx]) {
      ArrowScanColumnToDuckDB(scan_state, arrow_convert_data, output, idx, size,
                              remaining, approved);
    }
  }
  output.SetChildCardinality(approved);
  return approved;
}

}  // namespace duckdb
