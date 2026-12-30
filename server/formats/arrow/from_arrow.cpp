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

#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <limits>

#include "iresearch/types/blob.hpp"
#include "iresearch/types/limits.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/error/conversion_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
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
#include "server/formats/arrow/scan.hpp"
#include "server/formats/arrow/string_view_type.hpp"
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
  if constexpr (std::endian::native == std::endian::big) {
    for (idx_t i = 0; i < ValidityMask::EntryCount(count); ++i) {
      target[i] = std::byteswap(target[i]);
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
    if (parent_mask->CanHaveNull()) {
      for (idx_t i = 0; i < size; i++) {
        if (!parent_mask->RowIsValid(i)) {
          list_mask.SetInvalid(i);
        }
      }
    }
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
      for (idx_t j = 0; j < array_size; j++) {
        validity.SetInvalid(i * array_size + j);
      }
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
    if (parent_mask->CanHaveNull()) {
      for (idx_t i = 0; i < size; i++) {
        if (!parent_mask->RowIsValid(i)) {
          array_mask.SetInvalid(i);
        }
      }
    }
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
      throw InvalidInputException(
        "Arrow map contains duplicate key, which isn't supported by the MAP "
        "type");
    }
    case MapInvalidReason::NULL_KEY: {
      throw InvalidInputException(
        "Arrow map contains NULL as map key, which isn't supported by the MAP "
        "type");
    }
    default: {
      throw InternalException("MapInvalidReason not implemented");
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
  throw InvalidInputException(
    "Invalid string encoding found in Arrow data: value \"%s\" is not valid "
    "UTF8!",
    Blob::ToString(string_t(data, UnsafeNumericCast<uint32_t>(size))));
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
      throw ConversionException("Strings over 4GB are not supported");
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
static void DirectConversion(Vector& vector, ArrowArray& array,
                             idx_t chunk_offset, int64_t nested_offset,
                             uint64_t parent_offset, idx_t size,
                             const ROWS& rows) {
  auto internal_type = GetTypeIdSize(vector.GetType().InternalType());
  auto data_ptr = ArrowBufferData<data_t>(array, 1) +
                  internal_type * GetEffectiveOffset(
                                    array, NumericCast<int64_t>(parent_offset),
                                    chunk_offset, nested_offset);
  SetDirectData(vector, data_ptr, size, rows);
}

template<typename T, typename ROWS>
static void TimeConversion(Vector& vector, ArrowArray& array,
                           idx_t chunk_offset, int64_t nested_offset,
                           int64_t parent_offset, idx_t size,
                           int64_t conversion, const ROWS& rows) {
  auto tgt_writer = FlatVector::Writer<dtime_t>(vector, size);
  auto& validity_mask = FlatVector::ValidityMutable(vector);
  auto src_ptr =
    static_cast<const T*>(array.buffers[1]) +
    GetEffectiveOffset(array, parent_offset, chunk_offset, nested_offset);
  const int64_t day = Interval::MICROS_PER_DAY / conversion;
  if (validity_mask.CannotHaveNull()) {
    for (idx_t row = 0; row < size; row++) {
      const auto value = Time::CheckInDay(
        static_cast<int64_t>(src_ptr[rows[row]]), day, "Arrow");
      tgt_writer.WriteValue(dtime_t(value * conversion));
    }
  } else {
    for (idx_t row = 0; row < size; row++) {
      if (!validity_mask.RowIsValid(row)) {
        tgt_writer.WriteNull();
        continue;
      }
      const auto value = Time::CheckInDay(
        static_cast<int64_t>(src_ptr[rows[row]]), day, "Arrow");
      tgt_writer.WriteValue(dtime_t(value * conversion));
    }
  }
}

template<typename T, typename ROWS>
static void TimeNSConversion(Vector& vector, ArrowArray& array,
                             idx_t chunk_offset, int64_t nested_offset,
                             int64_t parent_offset, idx_t size,
                             int64_t conversion, const ROWS& rows) {
  auto tgt_ptr = FlatVector::GetDataMutable<dtime_ns_t>(vector);
  auto& validity_mask = FlatVector::ValidityMutable(vector);
  auto src_ptr =
    static_cast<const T*>(array.buffers[1]) +
    GetEffectiveOffset(array, parent_offset, chunk_offset, nested_offset);
  const int64_t day = Interval::NANOS_PER_DAY / conversion;
  if (validity_mask.CannotHaveNull()) {
    for (idx_t row = 0; row < size; row++) {
      const auto value = Time::CheckInDay(
        static_cast<int64_t>(src_ptr[rows[row]]), day, "Arrow");
      tgt_ptr[row].value = value * conversion;
    }
  } else {
    for (idx_t row = 0; row < size; row++) {
      if (!validity_mask.RowIsValid(row)) {
        continue;
      }
      const auto value = Time::CheckInDay(
        static_cast<int64_t>(src_ptr[rows[row]]), day, "Arrow");
      tgt_ptr[row].value = value * conversion;
    }
  }
}

template<typename ROWS>
static void UUIDConversion(Vector& vector, const ArrowArray& array,
                           idx_t chunk_offset, int64_t nested_offset,
                           int64_t parent_offset, idx_t size,
                           const ROWS& rows) {
  auto tgt_ptr = FlatVector::GetDataMutable<hugeint_t>(vector);
  auto& validity_mask = FlatVector::ValidityMutable(vector);
  auto src_ptr =
    static_cast<const hugeint_t*>(array.buffers[1]) +
    GetEffectiveOffset(array, parent_offset, chunk_offset, nested_offset);
  if (validity_mask.CannotHaveNull()) {
    for (idx_t row = 0; row < size; row++) {
      tgt_ptr[row] =
        BaseUUID::FromBlob(const_data_ptr_cast(src_ptr + rows[row]));
    }
  } else {
    for (idx_t row = 0; row < size; row++) {
      if (!validity_mask.RowIsValid(row)) {
        continue;
      }
      tgt_ptr[row] =
        BaseUUID::FromBlob(const_data_ptr_cast(src_ptr + rows[row]));
    }
  }
}

template<typename ROWS>
static void TimestampTZConversion(Vector& vector, ArrowArray& array,
                                  idx_t chunk_offset, int64_t nested_offset,
                                  int64_t parent_offset, idx_t size,
                                  int64_t conversion, const ROWS& rows) {
  auto tgt_ptr = FlatVector::GetDataMutable<timestamp_t>(vector);
  auto& validity_mask = FlatVector::ValidityMutable(vector);
  auto src_ptr =
    ArrowBufferData<int64_t>(array, 1) +
    GetEffectiveOffset(array, parent_offset, chunk_offset, nested_offset);
  if (validity_mask.CannotHaveNull()) {
    for (idx_t row = 0; row < size; row++) {
      if (!Timestamp::TryFromEpochUnits(src_ptr[rows[row]], conversion,
                                        tgt_ptr[row].value)) {
        throw ConversionException(
          "Could not convert TimestampTZ to Microsecond");
      }
    }
  } else {
    for (idx_t row = 0; row < size; row++) {
      if (!validity_mask.RowIsValid(row)) {
        continue;
      }
      if (!Timestamp::TryFromEpochUnits(src_ptr[rows[row]], conversion,
                                        tgt_ptr[row].value)) {
        throw ConversionException(
          "Could not convert TimestampTZ to Microsecond");
      }
    }
  }
}

template<typename ROWS>
static void IntervalConversionUs(Vector& vector, ArrowArray& array,
                                 idx_t chunk_offset, int64_t nested_offset,
                                 int64_t parent_offset, idx_t size,
                                 int64_t conversion, const ROWS& rows) {
  auto tgt_ptr = FlatVector::GetDataMutable<interval_t>(vector);
  auto src_ptr =
    ArrowBufferData<int64_t>(array, 1) +
    GetEffectiveOffset(array, parent_offset, chunk_offset, nested_offset);
  for (idx_t row = 0; row < size; row++) {
    tgt_ptr[row].days = 0;
    tgt_ptr[row].months = 0;
    if (!TryMultiplyOperator::Operation(src_ptr[rows[row]], conversion,
                                        tgt_ptr[row].micros)) {
      throw ConversionException("Could not convert Interval to Microsecond");
    }
  }
}

template<typename ROWS>
static void IntervalConversionMonths(Vector& vector, ArrowArray& array,
                                     idx_t chunk_offset, int64_t nested_offset,
                                     int64_t parent_offset, idx_t size,
                                     const ROWS& rows) {
  auto tgt_ptr = FlatVector::GetDataMutable<interval_t>(vector);
  auto src_ptr =
    ArrowBufferData<int32_t>(array, 1) +
    GetEffectiveOffset(array, parent_offset, chunk_offset, nested_offset);
  for (idx_t row = 0; row < size; row++) {
    tgt_ptr[row].days = 0;
    tgt_ptr[row].micros = 0;
    tgt_ptr[row].months = src_ptr[rows[row]];
  }
}

template<typename ROWS>
static void IntervalConversionMonthDayNanos(Vector& vector, ArrowArray& array,
                                            idx_t chunk_offset,
                                            int64_t nested_offset,
                                            int64_t parent_offset, idx_t size,
                                            const ROWS& rows) {
  auto tgt_ptr = FlatVector::GetDataMutable<interval_t>(vector);
  auto src_ptr =
    ArrowBufferData<ArrowInterval>(array, 1) +
    GetEffectiveOffset(array, parent_offset, chunk_offset, nested_offset);
  for (idx_t row = 0; row < size; row++) {
    auto& source = src_ptr[rows[row]];
    tgt_ptr[row].days = source.days;
    tgt_ptr[row].micros = source.nanoseconds / Interval::NANOS_PER_MICRO;
    tgt_ptr[row].months = source.months;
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
  idx_t begin = 0;
  idx_t end = count;
  while (begin < end) {
    idx_t middle = (begin + end) / 2;
    // begin < end implies middle < end
    if (offset >= static_cast<idx_t>(run_ends[middle].GetValue())) {
      // keep searching in [middle + 1, end)
      begin = middle + 1;
    } else {
      // offset < run_ends[middle], so keep searching in [begin, middle)
      end = middle;
    }
  }
  return begin;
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

  auto run = FindRunIndex(run_ends_data, compressed_size, scan_offset);
  idx_t logical_index = scan_offset;
  idx_t index = 0;
  if (!values_data.CanHaveNull()) {
    // None of the compressed values are NULL
    for (; run < compressed_size; ++run) {
      auto run_end_entry = run_ends_data[run];
      auto value_entry = values_data[run];
      auto& value = value_entry.GetValue();
      auto run_end = static_cast<idx_t>(run_end_entry.GetValueUnsafe());

      D_ASSERT(run_end > (logical_index + index));
      auto to_scan = run_end - (logical_index + index);
      // Cap the amount to scan so we don't go over size
      to_scan = std::min<idx_t>(to_scan, (count - index));

      for (idx_t i = 0; i < to_scan; i++) {
        result_data[index + i] = value;
      }
      index += to_scan;
      if (index >= count) {
        if (logical_index + index >= run_end) {
          // The last run was completed, forward the run index
          ++run;
        }
        break;
      }
    }
  } else {
    for (; run < compressed_size; ++run) {
      auto run_end_entry = run_ends_data[run];
      auto value_entry = values_data[run];
      auto run_end = static_cast<idx_t>(run_end_entry.GetValueUnsafe());

      D_ASSERT(run_end > (logical_index + index));
      auto to_scan = run_end - (logical_index + index);
      // Cap the amount to scan so we don't go over size
      to_scan = std::min<idx_t>(to_scan, (count - index));

      if (value_entry.IsValid()) {
        auto& value = value_entry.GetValue();
        for (idx_t i = 0; i < to_scan; i++) {
          result_data[index + i] = value;
          validity.SetValid(index + i);
        }
      } else {
        for (idx_t i = 0; i < to_scan; i++) {
          validity.SetInvalid(index + i);
        }
      }
      index += to_scan;
      if (index >= count) {
        if (logical_index + index >= run_end) {
          // The last run was completed, forward the run index
          ++run;
        }
        break;
      }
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

  switch (physical_type) {
    case PhysicalType::INT8:
      FlattenRunEnds<RUN_END_TYPE, int8_t>(result, run_end_encoding,
                                           compressed_size, scan_offset, size);
      break;
    case PhysicalType::INT16:
      FlattenRunEnds<RUN_END_TYPE, int16_t>(result, run_end_encoding,
                                            compressed_size, scan_offset, size);
      break;
    case PhysicalType::INT32:
      FlattenRunEnds<RUN_END_TYPE, int32_t>(result, run_end_encoding,
                                            compressed_size, scan_offset, size);
      break;
    case PhysicalType::INT64:
      FlattenRunEnds<RUN_END_TYPE, int64_t>(result, run_end_encoding,
                                            compressed_size, scan_offset, size);
      break;
    case PhysicalType::INT128:
      FlattenRunEnds<RUN_END_TYPE, hugeint_t>(
        result, run_end_encoding, compressed_size, scan_offset, size);
      break;
    case PhysicalType::UINT8:
      FlattenRunEnds<RUN_END_TYPE, uint8_t>(result, run_end_encoding,
                                            compressed_size, scan_offset, size);
      break;
    case PhysicalType::UINT16:
      FlattenRunEnds<RUN_END_TYPE, uint16_t>(
        result, run_end_encoding, compressed_size, scan_offset, size);
      break;
    case PhysicalType::UINT32:
      FlattenRunEnds<RUN_END_TYPE, uint32_t>(
        result, run_end_encoding, compressed_size, scan_offset, size);
      break;
    case PhysicalType::UINT64:
      FlattenRunEnds<RUN_END_TYPE, uint64_t>(
        result, run_end_encoding, compressed_size, scan_offset, size);
      break;
    case PhysicalType::BOOL:
      FlattenRunEnds<RUN_END_TYPE, bool>(result, run_end_encoding,
                                         compressed_size, scan_offset, size);
      break;
    case PhysicalType::FLOAT:
      FlattenRunEnds<RUN_END_TYPE, float>(result, run_end_encoding,
                                          compressed_size, scan_offset, size);
      break;
    case PhysicalType::DOUBLE:
      FlattenRunEnds<RUN_END_TYPE, double>(result, run_end_encoding,
                                           compressed_size, scan_offset, size);
      break;
    case PhysicalType::INTERVAL:
      FlattenRunEnds<RUN_END_TYPE, interval_t>(
        result, run_end_encoding, compressed_size, scan_offset, size);
      break;
    case PhysicalType::VARCHAR: {
      // Share the string heap, we don't need to allocate new strings, we just
      // reference the existing ones
      StringVector::AddHeapReference(result, values);
      FlattenRunEnds<RUN_END_TYPE, string_t>(
        result, run_end_encoding, compressed_size, scan_offset, size);
      break;
    }
    default:
      throw NotImplementedException(
        "RunEndEncoded value type '%s' not supported yet",
        magic_enum::enum_name(physical_type));
  }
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
  switch (physical_type) {
    case PhysicalType::INT16:
      FlattenRunEndsSwitch<int16_t>(vector, run_end_encoding, compressed_size,
                                    scan_offset, size);
      break;
    case PhysicalType::INT32:
      FlattenRunEndsSwitch<int32_t>(vector, run_end_encoding, compressed_size,
                                    scan_offset, size);
      break;
    case PhysicalType::INT64:
      FlattenRunEndsSwitch<int64_t>(vector, run_end_encoding, compressed_size,
                                    scan_offset, size);
      break;
    default:
      throw NotImplementedException(
        "Type '%s' not implemented for RunEndEncoding",
        magic_enum::enum_name(physical_type));
  }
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

template<typename TGT, typename SRC, typename ROWS>
void ConvertDecimalValues(SRC src_ptr, Vector& vector, ValidityMask& val_mask,
                          idx_t size, const ROWS& rows) {
  auto tgt_ptr = FlatVector::GetDataMutable<TGT>(vector);
  if (val_mask.CannotHaveNull()) {
    for (idx_t row = 0; row < size; row++) {
      tgt_ptr[row] = DecimalValue<TGT>(src_ptr[rows[row]]);
    }
    return;
  }
  for (idx_t row = 0; row < size; row++) {
    if (val_mask.RowIsValid(row)) {
      tgt_ptr[row] = DecimalValue<TGT>(src_ptr[rows[row]]);
    }
  }
}

template<typename TGT, typename SRC, typename ROWS>
void ConvertDecimalTo(const SRC* src_ptr, Vector& vector, ArrowArray& array,
                      idx_t size, int64_t nested_offset, uint64_t parent_offset,
                      idx_t chunk_offset, ValidityMask& val_mask,
                      const ROWS& rows) {
  if constexpr (sizeof(SRC) == sizeof(TGT)) {
    auto data = ArrowBufferData<data_t>(array, 1) +
                sizeof(TGT) *
                  GetEffectiveOffset(array, NumericCast<int64_t>(parent_offset),
                                     chunk_offset, nested_offset);
    SetDirectData(vector, data, size, rows);
  } else {
    ConvertDecimalValues<TGT>(src_ptr, vector, val_mask, size, rows);
  }
}

template<typename SRC, typename ROWS>
void ConvertDecimal(const SRC* src_ptr, Vector& vector, ArrowArray& array,
                    idx_t size, int64_t nested_offset, uint64_t parent_offset,
                    idx_t chunk_offset, ValidityMask& val_mask,
                    const ROWS& rows) {
  switch (vector.GetType().InternalType()) {
    case PhysicalType::INT16:
      ConvertDecimalTo<int16_t>(src_ptr, vector, array, size, nested_offset,
                                parent_offset, chunk_offset, val_mask, rows);
      break;
    case PhysicalType::INT32:
      ConvertDecimalTo<int32_t>(src_ptr, vector, array, size, nested_offset,
                                parent_offset, chunk_offset, val_mask, rows);
      break;
    case PhysicalType::INT64:
      ConvertDecimalTo<int64_t>(src_ptr, vector, array, size, nested_offset,
                                parent_offset, chunk_offset, val_mask, rows);
      break;
    case PhysicalType::INT128:
      ConvertDecimalTo<hugeint_t>(src_ptr, vector, array, size, nested_offset,
                                  parent_offset, chunk_offset, val_mask, rows);
      break;
    default:
      throw NotImplementedException(
        "Unsupported physical type for Decimal: %s",
        magic_enum::enum_name(vector.GetType().InternalType()));
  }
}

template<typename ROWS>
static bool ColumnArrowToDuckDBFlat(Vector& vector, ArrowArray& array,
                                    idx_t chunk_offset, idx_t size,
                                    const ArrowType& arrow_type,
                                    int64_t nested_offset,
                                    uint64_t parent_offset, const ROWS& rows,
                                    Utf8Validation utf8_validation) {
  switch (vector.GetType().id()) {
    case LogicalTypeId::SQLNULL:
      ConstantVector::SetNull(vector, count_t(size));
      break;
    case LogicalTypeId::BOOLEAN: {
      //! Arrow bit-packs boolean values
      //! Lets first figure out where we are in the source array
      auto effective_offset =
        GetEffectiveOffset(array, NumericCast<int64_t>(parent_offset),
                           chunk_offset, nested_offset);
      auto tgt_ptr = (uint8_t*)FlatVector::GetDataMutable(vector);
      if constexpr (ROWS::SELECTED) {
        auto bits = ArrowBufferData<uint8_t>(array, 1);
        for (idx_t row = 0; row < size; row++) {
          auto bit = effective_offset + rows[row];
          tgt_ptr[row] = static_cast<uint8_t>((bits[bit / 8] >> (bit % 8)) & 1);
        }
      } else {
        auto src_ptr =
          ArrowBufferData<uint8_t>(array, 1) + effective_offset / 8;
        int src_pos = 0;
        idx_t cur_bit = effective_offset % 8;
        for (idx_t row = 0; row < size; row++) {
          if ((src_ptr[src_pos] & (1 << cur_bit)) == 0) {
            tgt_ptr[row] = 0;
          } else {
            tgt_ptr[row] = 1;
          }
          cur_bit++;
          if (cur_bit == 8) {
            src_pos++;
            cur_bit = 0;
          }
        }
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
    case LogicalTypeId::TIME_TZ: {
      DirectConversion(vector, array, chunk_offset, nested_offset,
                       parent_offset, size, rows);
      break;
    }
    case LogicalTypeId::UUID:
      UUIDConversion(vector, array, chunk_offset, nested_offset,
                     NumericCast<int64_t>(parent_offset), size, rows);
      break;
    case LogicalTypeId::BLOB:
    case LogicalTypeId::BIT:
    case LogicalTypeId::BIGNUM:
    case LogicalTypeId::VARCHAR: {
      auto& string_info = arrow_type.GetTypeInfo<ArrowStringInfo>();
      auto size_type = string_info.GetSizeType();
      const auto utf8 = vector.GetType().id() == LogicalTypeId::VARCHAR;
      switch (size_type) {
        case ArrowVariableSizeType::SUPER_SIZE: {
          auto cdata = ArrowBufferData<char>(array, 2);
          auto offsets =
            ArrowBufferData<uint64_t>(array, 1) +
            GetEffectiveOffset(array, NumericCast<int64_t>(parent_offset),
                               chunk_offset, nested_offset);
          SetVectorString(vector, size, cdata, offsets, rows, utf8,
                          utf8_validation);
          break;
        }
        case ArrowVariableSizeType::NORMAL: {
          auto cdata = ArrowBufferData<char>(array, 2);
          auto offsets =
            ArrowBufferData<uint32_t>(array, 1) +
            GetEffectiveOffset(array, NumericCast<int64_t>(parent_offset),
                               chunk_offset, nested_offset);
          SetVectorString(vector, size, cdata, offsets, rows, utf8,
                          utf8_validation);
          break;
        }
        case ArrowVariableSizeType::VIEW: {
          SetVectorStringView(
            vector, size, array,
            GetEffectiveOffset(array, NumericCast<int64_t>(parent_offset),
                               chunk_offset, nested_offset),
            rows, utf8, utf8_validation);
          break;
        }
        case ArrowVariableSizeType::FIXED_SIZE: {
          SetValidityRows(vector, array, chunk_offset, size,
                          NumericCast<int64_t>(parent_offset), nested_offset,
                          rows);
          auto fixed_size = string_info.FixedSize();
          // Have to check validity mask before setting this up
          idx_t offset =
            GetEffectiveOffset(array, NumericCast<int64_t>(parent_offset),
                               chunk_offset, nested_offset);
          auto cdata = ArrowBufferData<char>(array, 1);
          auto blob_len = fixed_size;
          auto result = FlatVector::ScatterWriter<string_t>(vector);
          for (idx_t row_idx = 0; row_idx < size; row_idx++) {
            if (FlatVector::IsNull(vector, row_idx)) {
              continue;
            }
            auto bptr = cdata + (offset + rows[row_idx]) * blob_len;
            result[row_idx] =
              string_t(bptr, UnsafeNumericCast<uint32_t>(blob_len));
          }
        }
      }
      break;
    }
    case LogicalTypeId::DATE: {
      auto& datetime_info = arrow_type.GetTypeInfo<ArrowDateTimeInfo>();
      auto precision = datetime_info.GetDateTimeType();
      switch (precision) {
        case ArrowDateTimeType::DAYS: {
          DirectConversion(vector, array, chunk_offset, nested_offset,
                           parent_offset, size, rows);
          break;
        }
        case ArrowDateTimeType::MILLISECONDS: {
          //! convert date from nanoseconds to days
          auto src_ptr =
            ArrowBufferData<uint64_t>(array, 1) +
            GetEffectiveOffset(array, NumericCast<int64_t>(parent_offset),
                               chunk_offset, nested_offset);
          auto tgt_ptr = FlatVector::GetDataMutable<date_t>(vector);
          for (idx_t row = 0; row < size; row++) {
            tgt_ptr[row] = date_t(UnsafeNumericCast<int32_t>(
              static_cast<int64_t>(src_ptr[rows[row]]) /
              static_cast<int64_t>(1000 * 60 * 60 * 24)));
          }
          break;
        }
        default:
          throw NotImplementedException("Unsupported precision for Date Type ");
      }
      break;
    }
    case LogicalTypeId::TIME: {
      auto& datetime_info = arrow_type.GetTypeInfo<ArrowDateTimeInfo>();
      auto precision = datetime_info.GetDateTimeType();
      switch (precision) {
        case ArrowDateTimeType::SECONDS: {
          TimeConversion<int32_t>(vector, array, chunk_offset, nested_offset,
                                  NumericCast<int64_t>(parent_offset), size,
                                  1000000, rows);
          break;
        }
        case ArrowDateTimeType::MILLISECONDS: {
          TimeConversion<int32_t>(vector, array, chunk_offset, nested_offset,
                                  NumericCast<int64_t>(parent_offset), size,
                                  1000, rows);
          break;
        }
        case ArrowDateTimeType::MICROSECONDS: {
          TimeConversion<int64_t>(vector, array, chunk_offset, nested_offset,
                                  NumericCast<int64_t>(parent_offset), size, 1,
                                  rows);
          break;
        }
        case ArrowDateTimeType::NANOSECONDS: {
          auto tgt_ptr = FlatVector::GetDataMutable<dtime_t>(vector);
          auto src_ptr =
            ArrowBufferData<int64_t>(array, 1) +
            GetEffectiveOffset(array, NumericCast<int64_t>(parent_offset),
                               chunk_offset, nested_offset);
          auto& validity_mask = FlatVector::ValidityMutable(vector);
          for (idx_t row = 0; row < size; row++) {
            if (!validity_mask.RowIsValid(row)) {
              continue;
            }
            const auto value = Time::CheckInDay(
              src_ptr[rows[row]], Interval::NANOS_PER_DAY, "Arrow");
            tgt_ptr[row].value = value / Interval::NANOS_PER_MICRO;
          }
          break;
        }
        default:
          throw NotImplementedException("Unsupported precision for Time Type ");
      }
      break;
    }
    case LogicalTypeId::TIME_NS: {
      auto& datetime_info = arrow_type.GetTypeInfo<ArrowDateTimeInfo>();
      auto precision = datetime_info.GetDateTimeType();
      switch (precision) {
        case ArrowDateTimeType::SECONDS: {
          TimeNSConversion<int32_t>(vector, array, chunk_offset, nested_offset,
                                    NumericCast<int64_t>(parent_offset), size,
                                    1000000000, rows);
          break;
        }
        case ArrowDateTimeType::MILLISECONDS: {
          TimeNSConversion<int32_t>(vector, array, chunk_offset, nested_offset,
                                    NumericCast<int64_t>(parent_offset), size,
                                    1000000, rows);
          break;
        }
        case ArrowDateTimeType::MICROSECONDS: {
          TimeNSConversion<int64_t>(vector, array, chunk_offset, nested_offset,
                                    NumericCast<int64_t>(parent_offset), size,
                                    1000, rows);
          break;
        }
        case ArrowDateTimeType::NANOSECONDS: {
          TimeNSConversion<int64_t>(vector, array, chunk_offset, nested_offset,
                                    NumericCast<int64_t>(parent_offset), size,
                                    1, rows);
          break;
        }
        default:
          throw NotImplementedException(
            "Unsupported precision for TimeNS Type ");
      }
      break;
    }
    case LogicalTypeId::TIMESTAMP_TZ: {
      auto& datetime_info = arrow_type.GetTypeInfo<ArrowDateTimeInfo>();
      auto precision = datetime_info.GetDateTimeType();
      switch (precision) {
        case ArrowDateTimeType::SECONDS: {
          TimestampTZConversion(vector, array, chunk_offset, nested_offset,
                                NumericCast<int64_t>(parent_offset), size,
                                Interval::MICROS_PER_SEC, rows);
          break;
        }
        case ArrowDateTimeType::MILLISECONDS: {
          TimestampTZConversion(vector, array, chunk_offset, nested_offset,
                                NumericCast<int64_t>(parent_offset), size,
                                Interval::MICROS_PER_MSEC, rows);
          break;
        }
        case ArrowDateTimeType::MICROSECONDS: {
          DirectConversion(vector, array, chunk_offset, nested_offset,
                           parent_offset, size, rows);
          break;
        }
        case ArrowDateTimeType::NANOSECONDS: {
          auto tgt_ptr = FlatVector::GetDataMutable<timestamp_t>(vector);
          auto src_ptr =
            ArrowBufferData<int64_t>(array, 1) +
            GetEffectiveOffset(array, NumericCast<int64_t>(parent_offset),
                               chunk_offset, nested_offset);
          for (idx_t row = 0; row < size; row++) {
            tgt_ptr[row] = Timestamp::FromEpochNanoSecondsPossiblyInfinite(
              src_ptr[rows[row]]);
          }
          break;
        }
        default:
          throw NotImplementedException(
            "Unsupported precision for TimestampTZ(us) Type ");
      }
      break;
    }
    case LogicalTypeId::TIMESTAMP_TZ_NS: {
      auto& datetime_info = arrow_type.GetTypeInfo<ArrowDateTimeInfo>();
      auto precision = datetime_info.GetDateTimeType();
      switch (precision) {
        case ArrowDateTimeType::SECONDS:
          TimestampTZConversion(vector, array, chunk_offset, nested_offset,
                                NumericCast<int64_t>(parent_offset), size,
                                Interval::NANOS_PER_SEC, rows);
          break;
        case ArrowDateTimeType::MILLISECONDS:
          TimestampTZConversion(vector, array, chunk_offset, nested_offset,
                                NumericCast<int64_t>(parent_offset), size,
                                Interval::NANOS_PER_MSEC, rows);
          break;
        case ArrowDateTimeType::MICROSECONDS:
          TimestampTZConversion(vector, array, chunk_offset, nested_offset,
                                NumericCast<int64_t>(parent_offset), size,
                                Interval::NANOS_PER_MICRO, rows);
          break;
        case ArrowDateTimeType::NANOSECONDS:
          DirectConversion(vector, array, chunk_offset, nested_offset,
                           parent_offset, size, rows);
          break;
        default:
          throw NotImplementedException(
            "Unsupported precision for TimestampTZ(ns) Type ");
      }
      break;
    }
    case LogicalTypeId::INTERVAL: {
      auto& datetime_info = arrow_type.GetTypeInfo<ArrowDateTimeInfo>();
      auto precision = datetime_info.GetDateTimeType();
      switch (precision) {
        case ArrowDateTimeType::SECONDS: {
          IntervalConversionUs(vector, array, chunk_offset, nested_offset,
                               NumericCast<int64_t>(parent_offset), size,
                               1000000, rows);
          break;
        }
        case ArrowDateTimeType::DAYS:
        case ArrowDateTimeType::MILLISECONDS: {
          IntervalConversionUs(vector, array, chunk_offset, nested_offset,
                               NumericCast<int64_t>(parent_offset), size, 1000,
                               rows);
          break;
        }
        case ArrowDateTimeType::MICROSECONDS: {
          IntervalConversionUs(vector, array, chunk_offset, nested_offset,
                               NumericCast<int64_t>(parent_offset), size, 1,
                               rows);
          break;
        }
        case ArrowDateTimeType::NANOSECONDS: {
          auto tgt_ptr = FlatVector::GetDataMutable<interval_t>(vector);
          auto src_ptr =
            ArrowBufferData<int64_t>(array, 1) +
            GetEffectiveOffset(array, NumericCast<int64_t>(parent_offset),
                               chunk_offset, nested_offset);
          for (idx_t row = 0; row < size; row++) {
            tgt_ptr[row].micros = src_ptr[rows[row]] / 1000;
            tgt_ptr[row].days = 0;
            tgt_ptr[row].months = 0;
          }
          break;
        }
        case ArrowDateTimeType::MONTHS: {
          IntervalConversionMonths(vector, array, chunk_offset, nested_offset,
                                   NumericCast<int64_t>(parent_offset), size,
                                   rows);
          break;
        }
        case ArrowDateTimeType::MONTH_DAY_NANO: {
          IntervalConversionMonthDayNanos(
            vector, array, chunk_offset, nested_offset,
            NumericCast<int64_t>(parent_offset), size, rows);
          break;
        }
        default:
          throw NotImplementedException(
            "Unsupported precision for Interval/Duration Type ");
      }
      break;
    }
    case LogicalTypeId::DECIMAL: {
      auto& val_mask = FlatVector::ValidityMutable(vector);
      auto& datetime_info = arrow_type.GetTypeInfo<ArrowDecimalInfo>();
      auto bit_width = datetime_info.GetBitWidth();

      switch (bit_width) {
        case DecimalBitWidth::DECIMAL_32: {
          auto src_ptr =
            ArrowBufferData<int32_t>(array, 1) +
            GetEffectiveOffset(array, NumericCast<int64_t>(parent_offset),
                               chunk_offset, nested_offset);
          ConvertDecimal(src_ptr, vector, array, size, nested_offset,
                         parent_offset, chunk_offset, val_mask, rows);
          break;
        }

        case DecimalBitWidth::DECIMAL_64: {
          auto src_ptr =
            ArrowBufferData<int64_t>(array, 1) +
            GetEffectiveOffset(array, NumericCast<int64_t>(parent_offset),
                               chunk_offset, nested_offset);
          ConvertDecimal(src_ptr, vector, array, size, nested_offset,
                         parent_offset, chunk_offset, val_mask, rows);
          break;
        }

        case DecimalBitWidth::DECIMAL_128: {
          auto src_ptr =
            ArrowBufferData<hugeint_t>(array, 1) +
            GetEffectiveOffset(array, NumericCast<int64_t>(parent_offset),
                               chunk_offset, nested_offset);
          ConvertDecimal(src_ptr, vector, array, size, nested_offset,
                         parent_offset, chunk_offset, val_mask, rows);
          break;
        }
        default:
          throw NotImplementedException(
            "Unsupported precision for Arrow Decimal Type.");
      }
      break;
    }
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
  auto& child_state = array_state.GetChild(child_idx);
  const auto parent_offset = NumericCast<uint64_t>(array.offset) + array_offset;
  if (nested_offset != -1) {
    nested_offset += array.offset;
  }
  const auto set_nulls_of_parent = [&] {
    if (parent_mask.CannotHaveNull()) {
      return;
    }
    auto& child_mask = FlatVector::ValidityMutable(child);
    for (idx_t i = 0; i < size; ++i) {
      if (!parent_mask.RowIsValid(i)) {
        child_mask.SetInvalid(i);
      }
    }
  };
  ArrowToDuckDBConversion::SetValidityMask(
    child, child_array, chunk_offset, size, NumericCast<int64_t>(parent_offset),
    nested_offset);
  switch (child_type.GetPhysicalType()) {
    case ArrowArrayPhysicalType::DICTIONARY_ENCODED:
      ArrowToDuckDBConversion::ColumnArrowToDuckDBDictionary(
        child, child_array, chunk_offset, child_state, size, child_type,
        nested_offset, &parent_mask, parent_offset);
      return;
    case ArrowArrayPhysicalType::RUN_END_ENCODED:
      ArrowToDuckDBConversion::ColumnArrowToDuckDBRunEndEncoded(
        child, child_array, chunk_offset, child_state, size, child_type,
        nested_offset, &parent_mask, parent_offset);
      set_nulls_of_parent();
      return;
    case ArrowArrayPhysicalType::DEFAULT:
      set_nulls_of_parent();
      ArrowToDuckDBConversion::ColumnArrowToDuckDB(
        child, child_array, chunk_offset, child_state, size, child_type,
        nested_offset, &parent_mask, parent_offset, false);
      return;
  }
  throw NotImplementedException("ArrowArrayPhysicalType not recognized");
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
                               int64_t nested_offset, uint64_t parent_offset,
                               bool is_storage) {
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
      if (!is_storage) {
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

void ArrowToDuckDBConversion::ColumnArrowToDuckDB(
  Vector& vector, ArrowArray& array, idx_t chunk_offset,
  ArrowArrayScanState& array_state, idx_t size, const ArrowType& arrow_type,
  int64_t nested_offset, ValidityMask* parent_mask, uint64_t parent_offset,
  bool ignore_extensions) {
  D_ASSERT(!array.dictionary);
  if (!ignore_extensions && arrow_type.HasExtension()) {
    if (arrow_type.extension_data->arrow_to_duckdb) {
      // Convert the storage and then call the cast function
      // `size` is the child's own count, which for a nested child is not
      // bounded by STANDARD_VECTOR_SIZE -- size the storage vector for it (as
      // ArrowAppendData::AppendChild does).
      Vector input_data(arrow_type.extension_data->GetInternalType(),
                        std::max<idx_t>(size, STANDARD_VECTOR_SIZE));
      // Every caller has already established this column's top-level validity
      // on `vector` -- transfer it onto the storage vector, since the cast
      // function is responsible for carrying it through to its result (a
      // conversion that rebuilds the result does not preserve the pre-set
      // validity, and a spec-clean writer need not mirror a parent NULL in the
      // storage children's own validity).
      FlatVector::CopyValidity(input_data, vector, size);
      ColumnArrowToDuckDB(input_data, array, chunk_offset, array_state, size,
                          arrow_type, nested_offset, parent_mask, parent_offset,
                          /*ignore_extensions*/ true);
      FlatVector::SetSize(input_data, size);
      arrow_type.extension_data->arrow_to_duckdb(array_state.context,
                                                 input_data, vector, size);
      return;
    }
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
      //! Fill the children
      auto& struct_info = arrow_type.GetTypeInfo<ArrowStructInfo>();
      auto& child_entries = StructVector::GetEntries(vector);
      auto& struct_validity_mask = FlatVector::ValidityMutable(vector);
      for (idx_t child_idx = 0;
           child_idx < NumericCast<idx_t>(array.n_children); child_idx++) {
        ArrowChildToDuckDB(child_entries[child_idx], array, child_idx,
                           chunk_offset, array_state, size,
                           struct_info.GetChild(child_idx), nested_offset,
                           parent_offset, struct_validity_mask);
      }
      break;
    }
    case LogicalTypeId::UNION:
      ArrowToDuckDBUnion(vector, array, chunk_offset, array_state, size,
                         arrow_type, nested_offset, parent_offset,
                         ignore_extensions);
      break;
    default:
      if (!ColumnArrowToDuckDBFlat(
            vector, array, chunk_offset, size, arrow_type, nested_offset,
            parent_offset, ArrowSliceRows(), array_state.utf8_validation)) {
        throw NotImplementedException(
          "Unsupported type for arrow conversion: %s",
          vector.GetType().ToString());
      }
  }
  if (vector.GetBufferRef()) {
    vector.BufferMutable().AddAuxiliaryData(
      std::make_unique<ArrowAuxiliaryData>(array_state.owned_data));
  }
}

template<typename T>
static void SetSelectionVectorLoop(SelectionVector& sel, data_ptr_t indices_p,
                                   idx_t size) {
  auto indices = reinterpret_cast<T*>(indices_p);
  for (idx_t row = 0; row < size; row++) {
    sel.set_index(row, UnsafeNumericCast<idx_t>(indices[row]));
  }
}

template<typename T>
static void SetSelectionVectorLoopWithChecks(SelectionVector& sel,
                                             data_ptr_t indices_p, idx_t size) {
  auto indices = reinterpret_cast<T*>(indices_p);
  for (idx_t row = 0; row < size; row++) {
    if (indices[row] > std::numeric_limits<uint32_t>::max()) {
      throw ConversionException(
        "Only indices that fit on an uint32 are supported");
    }
    sel.set_index(row, NumericCast<idx_t>(indices[row]));
  }
}

template<typename T>
static void SetMaskedSelectionVectorLoop(SelectionVector& sel,
                                         data_ptr_t indices_p, idx_t size,
                                         ValidityMask& mask,
                                         idx_t last_element_pos) {
  auto indices = reinterpret_cast<T*>(indices_p);
  for (idx_t row = 0; row < size; row++) {
    if (mask.RowIsValid(row)) {
      sel.set_index(row, UnsafeNumericCast<idx_t>(indices[row]));
    } else {
      //! Need to point out to last element
      sel.set_index(row, last_element_pos);
    }
  }
}

static void SetSelectionVector(SelectionVector& sel, data_ptr_t indices_p,
                               const LogicalType& logical_type, idx_t size,
                               ValidityMask* mask = nullptr,
                               idx_t last_element_pos = 0) {
  sel.Initialize(size);

  if (mask) {
    switch (logical_type.id()) {
      case LogicalTypeId::UTINYINT:
        SetMaskedSelectionVectorLoop<uint8_t>(sel, indices_p, size, *mask,
                                              last_element_pos);
        break;
      case LogicalTypeId::TINYINT:
        SetMaskedSelectionVectorLoop<int8_t>(sel, indices_p, size, *mask,
                                             last_element_pos);
        break;
      case LogicalTypeId::USMALLINT:
        SetMaskedSelectionVectorLoop<uint16_t>(sel, indices_p, size, *mask,
                                               last_element_pos);
        break;
      case LogicalTypeId::SMALLINT:
        SetMaskedSelectionVectorLoop<int16_t>(sel, indices_p, size, *mask,
                                              last_element_pos);
        break;
      case LogicalTypeId::UINTEGER:
        if (last_element_pos > std::numeric_limits<uint32_t>::max()) {
          //! Its guaranteed that our indices will point to the last element, so
          //! just throw an error
          throw ConversionException(
            "Only indices that fit on an uint32 are supported");
        }
        SetMaskedSelectionVectorLoop<uint32_t>(sel, indices_p, size, *mask,
                                               last_element_pos);
        break;
      case LogicalTypeId::INTEGER:
        SetMaskedSelectionVectorLoop<int32_t>(sel, indices_p, size, *mask,
                                              last_element_pos);
        break;
      case LogicalTypeId::UBIGINT:
        if (last_element_pos > std::numeric_limits<uint32_t>::max()) {
          //! Its guaranteed that our indices will point to the last element, so
          //! just throw an error
          throw ConversionException(
            "Only indices that fit on an uint32 are supported");
        }
        SetMaskedSelectionVectorLoop<uint64_t>(sel, indices_p, size, *mask,
                                               last_element_pos);
        break;
      case LogicalTypeId::BIGINT:
        if (last_element_pos > std::numeric_limits<uint32_t>::max()) {
          //! Its guaranteed that our indices will point to the last element, so
          //! just throw an error
          throw ConversionException(
            "Only indices that fit on an uint32 are supported");
        }
        SetMaskedSelectionVectorLoop<int64_t>(sel, indices_p, size, *mask,
                                              last_element_pos);
        break;

      default:
        throw NotImplementedException(
          "(Arrow) Unsupported type for selection vectors %s",
          logical_type.ToString());
    }

  } else {
    switch (logical_type.id()) {
      case LogicalTypeId::UTINYINT:
        SetSelectionVectorLoop<uint8_t>(sel, indices_p, size);
        break;
      case LogicalTypeId::TINYINT:
        SetSelectionVectorLoop<int8_t>(sel, indices_p, size);
        break;
      case LogicalTypeId::USMALLINT:
        SetSelectionVectorLoop<uint16_t>(sel, indices_p, size);
        break;
      case LogicalTypeId::SMALLINT:
        SetSelectionVectorLoop<int16_t>(sel, indices_p, size);
        break;
      case LogicalTypeId::UINTEGER:
        SetSelectionVectorLoop<uint32_t>(sel, indices_p, size);
        break;
      case LogicalTypeId::INTEGER:
        SetSelectionVectorLoop<int32_t>(sel, indices_p, size);
        break;
      case LogicalTypeId::UBIGINT:
        if (last_element_pos > std::numeric_limits<uint32_t>::max()) {
          //! We need to check if our indexes fit in a uint32_t
          SetSelectionVectorLoopWithChecks<uint64_t>(sel, indices_p, size);
        } else {
          SetSelectionVectorLoop<uint64_t>(sel, indices_p, size);
        }
        break;
      case LogicalTypeId::BIGINT:
        if (last_element_pos > std::numeric_limits<uint32_t>::max()) {
          //! We need to check if our indexes fit in a uint32_t
          SetSelectionVectorLoopWithChecks<int64_t>(sel, indices_p, size);
        } else {
          SetSelectionVectorLoop<int64_t>(sel, indices_p, size);
        }
        break;
      default:
        throw ConversionException(
          "(Arrow) Unsupported type for selection vectors %s",
          logical_type.ToString());
    }
  }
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
    //! SetMaskedSelectionVectorLoop points NULL indices at last_element_pos (=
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
  if (parent_mask && parent_mask->CanHaveNull()) {
    for (idx_t i = 0; i < size; ++i) {
      if (!parent_mask->RowIsValid(i)) {
        indices_validity.SetInvalid(i);
      }
    }
  }
  SelectionVector sel;
  SetSelectionVector(
    sel, indices, offset_type, size,
    indices_validity.CanHaveNull() ? &indices_validity : nullptr,
    NumericCast<idx_t>(array.dictionary->length));
  vector.Slice(array_state.GetDictionary(), sel, size);
  vector.Verify();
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
    if constexpr (std::is_signed<T>::value) {
      negative = index < 0;
    }
    if (negative || static_cast<uint64_t>(index) >= dictionary_length) {
      throw InvalidInputException(absl::StrCat(
        "Arrow dictionary index ", index,
        " is out of range for a dictionary of ", dictionary_length, " values"));
    }
    positions.set_index(i, static_cast<idx_t>(index));
  }
}

static bool GatherDictionaryRows(Vector& vector, ArrowArray& array,
                                 idx_t chunk_offset,
                                 ArrowArrayScanState& array_state,
                                 const SelectionVector& rows, idx_t count,
                                 const ArrowType& arrow_type) {
  auto& dictionary_type = arrow_type.GetDictionary();
  auto& dictionary = *array.dictionary;
  const auto dictionary_length = NumericCast<idx_t>(dictionary.length);
  if (!array_state.CacheOutdated(array.dictionary) || dictionary_length == 0 ||
      vector.GetType().IsNested() ||
      dictionary_type.GetPhysicalType() != ArrowArrayPhysicalType::DEFAULT ||
      (dictionary_type.HasExtension() &&
       dictionary_type.extension_data->arrow_to_duckdb)) {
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
  if (HasValidityBitmap(array)) {
    const auto bit_offset = GetEffectiveOffset(array, 0, chunk_offset);
    const auto bits = ArrowBufferData<uint8_t>(array, 0);
    for (idx_t i = 0; i < count; i++) {
      const auto bit = bit_offset + rows.get_index(i);
      if (!(bits[bit / 8] & (1 << (bit % 8)))) {
        index_validity.SetInvalid(i);
      }
    }
  }
  const auto offset_type = arrow_type.GetDuckType();
  const auto indices = ArrowBufferData<data_t>(array, 1) +
                       GetTypeIdSize(offset_type.InternalType()) *
                         GetEffectiveOffset(array, 0, chunk_offset);
  SelectionVector positions(count);
  switch (offset_type.id()) {
    case LogicalTypeId::UTINYINT:
      GatherDictionaryIndices<uint8_t>(indices, rows, count, dictionary_length,
                                       index_validity, positions);
      break;
    case LogicalTypeId::TINYINT:
      GatherDictionaryIndices<int8_t>(indices, rows, count, dictionary_length,
                                      index_validity, positions);
      break;
    case LogicalTypeId::USMALLINT:
      GatherDictionaryIndices<uint16_t>(indices, rows, count, dictionary_length,
                                        index_validity, positions);
      break;
    case LogicalTypeId::SMALLINT:
      GatherDictionaryIndices<int16_t>(indices, rows, count, dictionary_length,
                                       index_validity, positions);
      break;
    case LogicalTypeId::UINTEGER:
      GatherDictionaryIndices<uint32_t>(indices, rows, count, dictionary_length,
                                        index_validity, positions);
      break;
    case LogicalTypeId::INTEGER:
      GatherDictionaryIndices<int32_t>(indices, rows, count, dictionary_length,
                                       index_validity, positions);
      break;
    case LogicalTypeId::UBIGINT:
      GatherDictionaryIndices<uint64_t>(indices, rows, count, dictionary_length,
                                        index_validity, positions);
      break;
    case LogicalTypeId::BIGINT:
      GatherDictionaryIndices<int64_t>(indices, rows, count, dictionary_length,
                                       index_validity, positions);
      break;
    default:
      return false;
  }
  ArrowSelectedRows selected{positions};
  SetValidityRows(vector, dictionary, 0, count, 0, -1, selected);
  if (!ColumnArrowToDuckDBFlat(vector, dictionary, 0, count, dictionary_type,
                               -1, 0, selected, array_state.utf8_validation)) {
    return false;
  }
  if (!index_validity.CannotHaveNull()) {
    auto& mask = FlatVector::ValidityMutable(vector);
    for (idx_t i = 0; i < count; i++) {
      if (!index_validity.RowIsValid(i)) {
        mask.SetInvalid(i);
      }
    }
  }
  if (vector.GetBufferRef()) {
    vector.BufferMutable().AddAuxiliaryData(
      std::make_unique<ArrowAuxiliaryData>(array_state.owned_data));
  }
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
    throw InvalidInputException("arrow_scan: released array passed");
  }
  if (array.length != parent_array.length) {
    throw InvalidInputException("arrow_scan: array length mismatch");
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
      !vector.GetType().IsNested() &&
      !(arrow_type.HasExtension() &&
        arrow_type.extension_data->arrow_to_duckdb)) {
    ArrowSelectedRows selected{*rows};
    SetValidityRows(vector, array, scan_state.chunk_offset, count,
                    parent_array.offset, -1, selected);
    if (!ColumnArrowToDuckDBFlat(vector, array, scan_state.chunk_offset, count,
                                 arrow_type, -1, 0, selected,
                                 array_state.utf8_validation)) {
      throw NotImplementedException("Unsupported type for arrow conversion: %s",
                                    vector.GetType().ToString());
    }
    if (vector.GetBufferRef()) {
      vector.BufferMutable().AddAuxiliaryData(
        std::make_unique<ArrowAuxiliaryData>(array_state.owned_data));
    }
    FlatVector::SetSize(vector, count);
    return;
  }

  if (rows &&
      array_physical_type == ArrowArrayPhysicalType::DICTIONARY_ENCODED &&
      GatherDictionaryRows(vector, array, scan_state.chunk_offset, array_state,
                           *rows, count, arrow_type)) {
    FlatVector::SetSize(vector, count);
    return;
  }
  if (array_physical_type == ArrowArrayPhysicalType::DEFAULT) {
    ArrowToDuckDBConversion::SetValidityMask(
      vector, array, scan_state.chunk_offset, size, parent_array.offset, -1);
  }
  ArrowToDuckDBConversion::ColumnArrowToDuckDBEncoded(
    vector, array, scan_state.chunk_offset, array_state, size, arrow_type);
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
  auto& expression = *entry->second;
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
