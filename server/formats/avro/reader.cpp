////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "server/formats/avro/reader.hpp"

#include "absl/base/internal/endian.h"
#include "absl/cleanup/cleanup.h"
#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/cache/caching_file_system.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/types/decimal.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/union.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/formats/csv/reader/file_handle.hpp"
#include "server/formats/csv/reader/options.hpp"
#include "server/formats/values/parsers.hpp"

namespace duckdb {
namespace {

constexpr idx_t HEADER_READ_BYTES = 64 * 1024;
constexpr idx_t READ_BYTES = 1024 * 1024;
constexpr idx_t RECORD_INDEX_BITS = 24;
constexpr idx_t MAX_BLOCK_OFFSET = idx_t(1) << (63 - RECORD_INDEX_BITS);
constexpr int64_t MAX_EMPTY_ITEMS = int64_t(1) << 32;

[[noreturn]] void ThrowData(const char* detail) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG(detail));
}

//! A number that could not be read: longer than ten bytes, or running past the
//! end of its block
[[noreturn]] [[gnu::noinline]] [[gnu::cold]] void ThrowNumber(bool read) {
  ThrowData(read ? "a value runs past the end of its bytes"
                 : "a varint is longer than ten bytes");
}

[[gnu::always_inline]] inline int64_t ReadLong(const char*& pos,
                                               const char* end) {
  int64_t value;
  const bool read = AvroReadLong(pos, value);
  if (!read || pos > end) {
    ThrowNumber(read);
  }
  return value;
}

[[gnu::always_inline]] inline void SkipLong(const char*& pos, const char* end) {
  auto at = const_data_ptr_cast(pos);
  uint64_t skipped;
  const bool read = TryReadPaddedVarint(at, skipped);
  pos = const_char_ptr_cast(at);
  if (!read || pos > end) {
    ThrowNumber(read);
  }
}

[[gnu::always_inline]] inline int32_t ReadInt(const char*& pos,
                                              const char* end) {
  const int64_t value = ReadLong(pos, end);
  if (value < std::numeric_limits<int32_t>::min() ||
      value > std::numeric_limits<int32_t>::max()) {
    ThrowData("an int is out of range");
  }
  return static_cast<int32_t>(value);
}

[[gnu::always_inline]] inline idx_t ReadLength(const char*& pos,
                                               const char* end) {
  const int64_t length = ReadLong(pos, end);
  if (length < 0 ||
      static_cast<idx_t>(length) > static_cast<idx_t>(end - pos)) {
    ThrowData("a length is negative or runs past the end of its block");
  }
  return static_cast<idx_t>(length);
}

inline void Need(const char* pos, const char* end, idx_t bytes) {
  if (bytes > static_cast<idx_t>(end - pos)) {
    ThrowData("a value runs past the end of its block");
  }
}

inline idx_t ReadBranch(const AvroNode& node, const char*& pos,
                        const char* end) {
  const int64_t branch = ReadLong(pos, end);
  if (branch < 0 || static_cast<idx_t>(branch) >= node.children.size()) {
    ThrowData("a union branch index is out of range");
  }
  return static_cast<idx_t>(branch);
}

[[gnu::always_inline]] inline void StringRef(const char* pos, idx_t length,
                                             const char* end, string_t& out) {
  if (length > std::numeric_limits<uint32_t>::max()) {
    ThrowData("a string or bytes value is larger than 4 GiB");
  }
  MakeString(pos, length, end, out);
}

[[gnu::always_inline]] inline void CheckUtf8(const char* pos, idx_t length) {
  if (!irs::utf8_utils::IsValid(pos, length)) {
    ThrowData("a string is not valid UTF-8");
  }
}

void DecodeValidatedString(const AvroNode& node, const char*& pos,
                           const char* end, Vector& target, string_t& out) {
  const idx_t length = ReadLength(pos, end);
  switch (
    ValidateOrRepairUtf8(node.utf8_validation, &target, pos, length, out)) {
    case Utf8Checked::VALID:
      StringRef(pos, length, end, out);
      break;
    case Utf8Checked::REPAIRED:
      break;
    case Utf8Checked::INVALID:
      ThrowData("a string is not valid UTF-8");
  }
  pos += length;
}

bool CanBeEmpty(const AvroNode& node) {
  switch (node.kind) {
    case AvroKind::NULL_TYPE:
      return true;
    case AvroKind::FIXED:
      return node.size == 0;
    case AvroKind::RECORD:
      for (auto& child : node.children) {
        if (!CanBeEmpty(child)) {
          return false;
        }
      }
      return true;
    default:
      return false;
  }
}

idx_t ReadBlockCount(const AvroNode& node, const char*& pos, const char* end,
                     idx_t& bytes) {
  int64_t count = ReadLong(pos, end);
  bytes = DConstants::INVALID_INDEX;
  if (count < 0) {
    if (count == std::numeric_limits<int64_t>::min()) {
      ThrowData("an array or map block count is out of range");
    }
    count = -count;
    bytes = ReadLength(pos, end);
  }
  const bool empty_items =
    node.kind != AvroKind::MAP && CanBeEmpty(node.children[0]);
  if ((!empty_items && count > end - pos) ||
      (empty_items && count > MAX_EMPTY_ITEMS)) {
    ThrowData("an array or map block count exceeds its data");
  }
  return static_cast<idx_t>(count);
}

void Skip(const AvroNode& node, const char*& pos, const char* end);

void SkipBlocks(const AvroNode& node, const char*& pos, const char* end) {
  while (true) {
    idx_t bytes;
    const idx_t count = ReadBlockCount(node, pos, end, bytes);
    if (count == 0) {
      return;
    }
    if (bytes != DConstants::INVALID_INDEX) {
      pos += bytes;
      continue;
    }
    for (idx_t i = 0; i < count; i++) {
      if (node.kind == AvroKind::MAP) {
        pos += ReadLength(pos, end);
      }
      Skip(node.children[0], pos, end);
    }
  }
}

void Skip(const AvroNode& node, const char*& pos, const char* end) {
  switch (node.kind) {
    case AvroKind::NULL_TYPE:
      return;
    case AvroKind::BOOLEAN:
      Need(pos, end, 1);
      pos++;
      return;
    case AvroKind::INT:
    case AvroKind::LONG:
    case AvroKind::ENUM:
      ReadLong(pos, end);
      return;
    case AvroKind::FLOAT:
      Need(pos, end, sizeof(float));
      pos += sizeof(float);
      return;
    case AvroKind::DOUBLE:
      Need(pos, end, sizeof(double));
      pos += sizeof(double);
      return;
    case AvroKind::BYTES:
    case AvroKind::STRING:
      pos += ReadLength(pos, end);
      return;
    case AvroKind::FIXED:
      Need(pos, end, node.size);
      pos += node.size;
      return;
    case AvroKind::RECORD:
      for (auto& child : node.children) {
        Skip(child, pos, end);
      }
      return;
    case AvroKind::ARRAY:
    case AvroKind::MAP:
      SkipBlocks(node, pos, end);
      return;
    case AvroKind::UNION:
      Skip(node.children[ReadBranch(node, pos, end)], pos, end);
      return;
  }
}

void SetNull(Vector& target, idx_t row) {
  FlatVector::SetNull(target, row, true);
  if (target.GetType().InternalType() == PhysicalType::LIST) {
    FlatVector::GetDataMutableUnsafe<list_entry_t>(target)[row] =
      list_entry_t(ListVector::GetListSize(target), 0);
  }
}

template<typename T, bool FIXED>
void DecodeDecimal(const AvroNode& node, const char*& pos, const char* end,
                   Vector& target, idx_t row) {
  idx_t size;
  if constexpr (FIXED) {
    size = node.size;
    Need(pos, end, size);
  } else {
    size = ReadLength(pos, end);
  }
  if (!Decimal::TryDecodeBigEndian(
        const_data_ptr_cast(pos), size,
        FlatVector::GetDataMutableUnsafe<T>(target)[row])) {
    ThrowData("a decimal value does not fit its precision");
  }
  pos += size;
}

AvroDecode DecimalDecode(PhysicalType physical, bool fixed) {
  switch (physical) {
    case PhysicalType::INT16:
      return fixed ? AvroDecode::DECIMAL_FIXED_INT16
                   : AvroDecode::DECIMAL_BYTES_INT16;
    case PhysicalType::INT32:
      return fixed ? AvroDecode::DECIMAL_FIXED_INT32
                   : AvroDecode::DECIMAL_BYTES_INT32;
    case PhysicalType::INT64:
      return fixed ? AvroDecode::DECIMAL_FIXED_INT64
                   : AvroDecode::DECIMAL_BYTES_INT64;
    default:
      return fixed ? AvroDecode::DECIMAL_FIXED_INT128
                   : AvroDecode::DECIMAL_BYTES_INT128;
  }
}

template<AvroDecode KIND>
[[gnu::always_inline]] inline void DecodeScalar(const char*& pos,
                                                const char* end,
                                                data_ptr_t data, idx_t row) {
  if constexpr (KIND == AvroDecode::BOOLEAN) {
    Need(pos, end, 1);
    reinterpret_cast<bool*>(data)[row] = *pos != 0;
    pos++;
  } else if constexpr (KIND == AvroDecode::INT) {
    reinterpret_cast<int32_t*>(data)[row] = ReadInt(pos, end);
  } else if constexpr (KIND == AvroDecode::TIME_MILLIS) {
    reinterpret_cast<int64_t*>(data)[row] =
      Time::CheckInDay(ReadInt(pos, end),
                       Interval::MSECS_PER_SEC * Interval::SECS_PER_DAY,
                       "Avro") *
      Interval::MICROS_PER_MSEC;
  } else if constexpr (KIND == AvroDecode::TIME_MICROS) {
    reinterpret_cast<int64_t*>(data)[row] =
      Time::CheckInDay(ReadLong(pos, end), Interval::MICROS_PER_DAY, "Avro");
  } else if constexpr (KIND == AvroDecode::LONG) {
    reinterpret_cast<int64_t*>(data)[row] = ReadLong(pos, end);
  } else if constexpr (KIND == AvroDecode::TIMESTAMP_MILLIS) {
    int64_t micros;
    if (!Timestamp::TryFromEpochUnits(ReadLong(pos, end),
                                      Interval::MICROS_PER_MSEC, micros)) {
      ThrowData("a timestamp-millis value is out of range");
    }
    reinterpret_cast<int64_t*>(data)[row] = micros;
  } else if constexpr (KIND == AvroDecode::FLOAT ||
                       KIND == AvroDecode::DOUBLE) {
    using T = std::conditional_t<KIND == AvroDecode::FLOAT, float, double>;
    Need(pos, end, sizeof(T));
    reinterpret_cast<T*>(data)[row] = absl::little_endian::Load<T>(pos);
    pos += sizeof(T);
  } else if constexpr (KIND == AvroDecode::STRING ||
                       KIND == AvroDecode::BYTES) {
    const idx_t length = ReadLength(pos, end);
    if constexpr (KIND == AvroDecode::STRING) {
      CheckUtf8(pos, length);
    }
    StringRef(pos, length, end, reinterpret_cast<string_t*>(data)[row]);
    pos += length;
  }
}

void Decode(const AvroNode& node, const char*& pos, const char* end,
            Vector& target, idx_t row);

template<typename DECODE_BLOCK>
void DecodeBlocks(const AvroNode& node, const char*& pos, const char* end,
                  Vector& target, idx_t row, DECODE_BLOCK&& decode_block) {
  const idx_t offset = ListVector::GetListSize(target);
  idx_t total = 0;
  while (true) {
    idx_t bytes;
    const idx_t count = ReadBlockCount(node, pos, end, bytes);
    if (count == 0) {
      break;
    }
    ListVector::Reserve(target, offset + total + count);
    decode_block(offset + total, count);
    total += count;
  }
  FlatVector::GetDataMutableUnsafe<list_entry_t>(target)[row] =
    list_entry_t(offset, total);
  ListVector::SetListSize(target, offset + total);
}

void DecodeArray(const AvroNode& node, const char*& pos, const char* end,
                 Vector& target, idx_t row) {
  DecodeBlocks(node, pos, end, target, row, [&](idx_t first, idx_t count) {
    auto& child = ListVector::GetChildMutable(target);
    for (idx_t i = 0; i < count; i++) {
      Decode(node.children[0], pos, end, child, first + i);
    }
  });
}

void CheckMapKeys(const Vector& target, idx_t row) {
  auto& validity = FlatVector::Validity(MapVector::GetKeys(target));
  if (validity.CannotHaveNull()) {
    return;
  }
  const auto entry = FlatVector::GetData<list_entry_t>(target)[row];
  for (idx_t i = entry.offset; i < entry.offset + entry.length; i++) {
    if (!validity.RowIsValid(i)) {
      ThrowData("a map key is NULL");
    }
  }
}

void DecodeMap(const AvroNode& node, const char*& pos, const char* end,
               Vector& target, idx_t row) {
  DecodeBlocks(node, pos, end, target, row, [&](idx_t first, idx_t count) {
    auto& values = MapVector::GetValues(target);
    auto key_data =
      FlatVector::GetDataMutableUnsafe<string_t>(MapVector::GetKeys(target));
    for (idx_t i = 0; i < count; i++) {
      if (node.ascii) {
        const idx_t length = ReadLength(pos, end);
        StringRef(pos, length, end, key_data[first + i]);
        pos += length;
      } else {
        DecodeValidatedString(node, pos, end, MapVector::GetKeys(target),
                              key_data[first + i]);
      }
      Decode(node.children[0], pos, end, values, first + i);
    }
  });
}

void DecodeUnion(const AvroNode& node, const char*& pos, const char* end,
                 Vector& target, idx_t row) {
  const idx_t branch = ReadBranch(node, pos, end);
  const idx_t member = node.members[branch];
  if (member == DConstants::INVALID_INDEX) {
    Skip(node.children[branch], pos, end);
    SetNull(target, row);
    return;
  }
  if (node.decode == AvroDecode::NULLABLE) {
    Decode(node.children[branch], pos, end, target, row);
    return;
  }
  FlatVector::GetDataMutableUnsafe<union_tag_t>(
    UnionVector::GetTags(target))[row] = static_cast<union_tag_t>(member);
  const idx_t member_count = UnionType::GetMemberCount(target.GetType());
  for (idx_t i = 0; i < member_count; i++) {
    if (i != member) {
      SetNull(UnionVector::GetMember(target, i), row);
    }
  }
  Decode(node.children[branch], pos, end,
         UnionVector::GetMember(target, member), row);
}

void Decode(const AvroNode& node, const char*& pos, const char* end,
            Vector& target, idx_t row) {
  switch (node.decode) {
    case AvroDecode::NULL_VALUE:
    case AvroDecode::EMPTY_RECORD:
      SetNull(target, row);
      return;
    case AvroDecode::BOOLEAN:
      return DecodeScalar<AvroDecode::BOOLEAN>(
        pos, end, FlatVector::GetDataMutableUnsafe(target), row);
    case AvroDecode::INT:
    case AvroDecode::DATE:
      return DecodeScalar<AvroDecode::INT>(
        pos, end, FlatVector::GetDataMutableUnsafe(target), row);
    case AvroDecode::TIME_MILLIS:
      return DecodeScalar<AvroDecode::TIME_MILLIS>(
        pos, end, FlatVector::GetDataMutableUnsafe(target), row);
    case AvroDecode::TIME_MICROS:
      return DecodeScalar<AvroDecode::TIME_MICROS>(
        pos, end, FlatVector::GetDataMutableUnsafe(target), row);
    case AvroDecode::LONG:
      return DecodeScalar<AvroDecode::LONG>(
        pos, end, FlatVector::GetDataMutableUnsafe(target), row);
    case AvroDecode::TIMESTAMP_MILLIS:
      return DecodeScalar<AvroDecode::TIMESTAMP_MILLIS>(
        pos, end, FlatVector::GetDataMutableUnsafe(target), row);
    case AvroDecode::FLOAT:
      return DecodeScalar<AvroDecode::FLOAT>(
        pos, end, FlatVector::GetDataMutableUnsafe(target), row);
    case AvroDecode::DOUBLE:
      return DecodeScalar<AvroDecode::DOUBLE>(
        pos, end, FlatVector::GetDataMutableUnsafe(target), row);
    case AvroDecode::STRING:
      return DecodeValidatedString(
        node, pos, end, target,
        FlatVector::GetDataMutableUnsafe<string_t>(target)[row]);
    case AvroDecode::UUID_STRING: {
      const idx_t length = ReadLength(pos, end);
      hugeint_t value;
      if (!BaseUUID::FromString(std::string_view(pos, length), value, true)) {
        ThrowData("a uuid string is not a valid UUID");
      }
      FlatVector::GetDataMutableUnsafe<hugeint_t>(target)[row] = value;
      pos += length;
      return;
    }
    case AvroDecode::BYTES:
      return DecodeScalar<AvroDecode::BYTES>(
        pos, end, FlatVector::GetDataMutableUnsafe(target), row);
    case AvroDecode::DECIMAL_BYTES_INT16:
      return DecodeDecimal<int16_t, false>(node, pos, end, target, row);
    case AvroDecode::DECIMAL_BYTES_INT32:
      return DecodeDecimal<int32_t, false>(node, pos, end, target, row);
    case AvroDecode::DECIMAL_BYTES_INT64:
      return DecodeDecimal<int64_t, false>(node, pos, end, target, row);
    case AvroDecode::DECIMAL_BYTES_INT128:
      return DecodeDecimal<hugeint_t, false>(node, pos, end, target, row);
    case AvroDecode::FIXED:
      Need(pos, end, node.size);
      StringRef(pos, node.size, end,
                FlatVector::GetDataMutableUnsafe<string_t>(target)[row]);
      pos += node.size;
      return;
    case AvroDecode::UUID_FIXED:
      Need(pos, end, node.size);
      FlatVector::GetDataMutableUnsafe<hugeint_t>(target)[row] =
        BaseUUID::FromBlob(const_data_ptr_cast(pos));
      pos += node.size;
      return;
    case AvroDecode::DECIMAL_FIXED_INT16:
      return DecodeDecimal<int16_t, true>(node, pos, end, target, row);
    case AvroDecode::DECIMAL_FIXED_INT32:
      return DecodeDecimal<int32_t, true>(node, pos, end, target, row);
    case AvroDecode::DECIMAL_FIXED_INT64:
      return DecodeDecimal<int64_t, true>(node, pos, end, target, row);
    case AvroDecode::DECIMAL_FIXED_INT128:
      return DecodeDecimal<hugeint_t, true>(node, pos, end, target, row);
    case AvroDecode::DURATION: {
      Need(pos, end, node.size);
      FlatVector::GetDataMutableUnsafe<interval_t>(target)[row] =
        Interval::FromMonthDayMillis(const_data_ptr_cast(pos));
      pos += node.size;
      return;
    }
    case AvroDecode::ENUM: {
      const int64_t index = ReadLong(pos, end);
      if (index < 0 || static_cast<idx_t>(index) >= node.size) {
        ThrowData("an enum index is out of range");
      }
      switch (node.physical) {
        case PhysicalType::UINT8:
          FlatVector::GetDataMutableUnsafe<uint8_t>(target)[row] =
            static_cast<uint8_t>(index);
          return;
        case PhysicalType::UINT16:
          FlatVector::GetDataMutableUnsafe<uint16_t>(target)[row] =
            static_cast<uint16_t>(index);
          return;
        default:
          FlatVector::GetDataMutableUnsafe<uint32_t>(target)[row] =
            static_cast<uint32_t>(index);
          return;
      }
    }
    case AvroDecode::RECORD: {
      auto& entries = StructVector::GetEntries(target);
      for (idx_t i = 0; i < node.children.size(); i++) {
        Decode(node.children[i], pos, end, entries[i], row);
      }
      return;
    }
    case AvroDecode::ARRAY:
      DecodeArray(node, pos, end, target, row);
      return;
    case AvroDecode::ARRAY_MAP:
      DecodeArray(node, pos, end, target, row);
      CheckMapKeys(target, row);
      return;
    case AvroDecode::MAP:
      DecodeMap(node, pos, end, target, row);
      return;
    case AvroDecode::UNION:
    case AvroDecode::NULLABLE:
      DecodeUnion(node, pos, end, target, row);
      return;
  }
}

[[gnu::always_inline]] inline bool FastBranch(const AvroNode& node,
                                              const char*& pos, const char* end,
                                              const AvroTarget& target,
                                              idx_t row) {
  if (node.decode != AvroDecode::NULLABLE) {
    return true;
  }
  Need(pos, end, 1);
  const auto branch = static_cast<uint8_t>(*pos);
  if (branch == node.null_byte) {
    pos++;
    target.validity->SetInvalid(row);
    return false;
  }
  if (branch != node.value_byte) {
    Decode(node, pos, end, *target.vector, row);
    return false;
  }
  pos++;
  return true;
}

[[gnu::always_inline]] inline void DecodeFast(const AvroNode& node,
                                              const char*& pos, const char* end,
                                              const AvroTarget& target,
                                              idx_t row) {
  if (!FastBranch(node, pos, end, target, row)) {
    return;
  }
  switch (node.fast) {
    case AvroFast::BOOLEAN:
      return DecodeScalar<AvroDecode::BOOLEAN>(pos, end, target.data, row);
    case AvroFast::INT:
      return DecodeScalar<AvroDecode::INT>(pos, end, target.data, row);
    case AvroFast::TIME_MILLIS:
      return DecodeScalar<AvroDecode::TIME_MILLIS>(pos, end, target.data, row);
    case AvroFast::TIME_MICROS:
      return DecodeScalar<AvroDecode::TIME_MICROS>(pos, end, target.data, row);
    case AvroFast::LONG:
      return DecodeScalar<AvroDecode::LONG>(pos, end, target.data, row);
    case AvroFast::TIMESTAMP_MILLIS:
      return DecodeScalar<AvroDecode::TIMESTAMP_MILLIS>(pos, end, target.data,
                                                        row);
    case AvroFast::FLOAT:
      return DecodeScalar<AvroDecode::FLOAT>(pos, end, target.data, row);
    case AvroFast::DOUBLE:
      return DecodeScalar<AvroDecode::DOUBLE>(pos, end, target.data, row);
    case AvroFast::STRING:
      return DecodeScalar<AvroDecode::STRING>(pos, end, target.data, row);
    case AvroFast::BYTES:
      return DecodeScalar<AvroDecode::BYTES>(pos, end, target.data, row);
    case AvroFast::NONE:
      break;
  }
  Decode(node, pos, end, *target.vector, row);
}

[[gnu::always_inline]] inline void SkipFast(const AvroNode& node,
                                            const char*& pos, const char* end) {
  if (node.decode == AvroDecode::NULLABLE) {
    Need(pos, end, 1);
    const auto branch = static_cast<uint8_t>(*pos);
    if (branch == node.null_byte) {
      pos++;
      return;
    }
    if (branch != node.value_byte) {
      Skip(node, pos, end);
      return;
    }
    pos++;
  }
  switch (node.fast) {
    case AvroFast::BOOLEAN:
      Need(pos, end, 1);
      pos++;
      return;
    case AvroFast::INT:
    case AvroFast::TIME_MILLIS:
    case AvroFast::TIME_MICROS:
    case AvroFast::LONG:
    case AvroFast::TIMESTAMP_MILLIS:
      SkipLong(pos, end);
      return;
    case AvroFast::FLOAT:
      Need(pos, end, sizeof(float));
      pos += sizeof(float);
      return;
    case AvroFast::DOUBLE:
      Need(pos, end, sizeof(double));
      pos += sizeof(double);
      return;
    case AvroFast::STRING:
    case AvroFast::BYTES:
      pos += ReadLength(pos, end);
      return;
    case AvroFast::NONE:
      break;
  }
  Skip(node, pos, end);
}

AvroFast FastOf(AvroDecode decode) {
  switch (decode) {
    case AvroDecode::BOOLEAN:
      return AvroFast::BOOLEAN;
    case AvroDecode::INT:
    case AvroDecode::DATE:
      return AvroFast::INT;
    case AvroDecode::TIME_MILLIS:
      return AvroFast::TIME_MILLIS;
    case AvroDecode::TIME_MICROS:
      return AvroFast::TIME_MICROS;
    case AvroDecode::LONG:
      return AvroFast::LONG;
    case AvroDecode::TIMESTAMP_MILLIS:
      return AvroFast::TIMESTAMP_MILLIS;
    case AvroDecode::FLOAT:
      return AvroFast::FLOAT;
    case AvroDecode::DOUBLE:
      return AvroFast::DOUBLE;
    case AvroDecode::STRING:
      return AvroFast::STRING;
    case AvroDecode::BYTES:
      return AvroFast::BYTES;
    default:
      return AvroFast::NONE;
  }
}

bool ValidatesUtf8(const AvroNode& node) {
  if (node.decode == AvroDecode::STRING || node.decode == AvroDecode::MAP) {
    return true;
  }
  for (auto& child : node.children) {
    if (ValidatesUtf8(child)) {
      return true;
    }
  }
  return false;
}

void HoldStrings(Vector& target,
                 std::span<const std::shared_ptr<RowBytes>> pins) {
  switch (target.GetType().InternalType()) {
    case PhysicalType::VARCHAR:
      for (auto& pin : pins) {
        StringVector::AddAuxiliaryData(target,
                                       std::make_unique<RowBytesHolder>(pin));
      }
      return;
    case PhysicalType::STRUCT:
      for (auto& child : StructVector::GetEntries(target)) {
        HoldStrings(child, pins);
      }
      return;
    case PhysicalType::LIST:
      HoldStrings(ListVector::GetChildMutable(target), pins);
      return;
    default:
      return;
  }
}

}  // namespace

AvroNode AvroNode::Plan(const AvroType& type, Utf8Validation utf8_validation,
                        bool ascii) {
  AvroNode node;
  node.kind = type.kind;
  node.utf8_validation = utf8_validation;
  node.ascii = ascii;
  const auto id = type.duckdb_type.id();
  switch (type.kind) {
    case AvroKind::NULL_TYPE:
      node.decode = AvroDecode::NULL_VALUE;
      break;
    case AvroKind::BOOLEAN:
      node.decode = AvroDecode::BOOLEAN;
      break;
    case AvroKind::INT:
      node.decode = id == LogicalTypeId::DATE   ? AvroDecode::DATE
                    : id == LogicalTypeId::TIME ? AvroDecode::TIME_MILLIS
                                                : AvroDecode::INT;
      break;
    case AvroKind::LONG:
      node.decode = id == LogicalTypeId::TIME ? AvroDecode::TIME_MICROS
                    : type.unit == AvroTimeUnit::MILLIS
                      ? AvroDecode::TIMESTAMP_MILLIS
                      : AvroDecode::LONG;
      break;
    case AvroKind::FLOAT:
      node.decode = AvroDecode::FLOAT;
      break;
    case AvroKind::DOUBLE:
      node.decode = AvroDecode::DOUBLE;
      break;
    case AvroKind::STRING:
      node.decode = id == LogicalTypeId::UUID ? AvroDecode::UUID_STRING
                    : ascii                   ? AvroDecode::BYTES
                                              : AvroDecode::STRING;
      break;
    case AvroKind::BYTES:
      node.physical = type.duckdb_type.InternalType();
      node.decode = id == LogicalTypeId::DECIMAL
                      ? DecimalDecode(node.physical, false)
                      : AvroDecode::BYTES;
      break;
    case AvroKind::FIXED:
      node.size = type.fixed_size;
      node.physical = type.duckdb_type.InternalType();
      node.decode = id == LogicalTypeId::UUID ? AvroDecode::UUID_FIXED
                    : id == LogicalTypeId::DECIMAL
                      ? DecimalDecode(node.physical, true)
                    : id == LogicalTypeId::INTERVAL ? AvroDecode::DURATION
                                                    : AvroDecode::FIXED;
      break;
    case AvroKind::ENUM:
      node.decode = AvroDecode::ENUM;
      node.size = EnumType::GetSize(type.duckdb_type);
      node.physical = type.duckdb_type.InternalType();
      break;
    case AvroKind::RECORD:
      node.decode = id == LogicalTypeId::SQLNULL ? AvroDecode::EMPTY_RECORD
                                                 : AvroDecode::RECORD;
      irs::containers::ReserveMore(node.children, type.children.size());
      for (auto& child : type.children) {
        node.children.push_back(Plan(child.second, utf8_validation, ascii));
      }
      break;
    case AvroKind::ARRAY:
      node.decode =
        id == LogicalTypeId::MAP ? AvroDecode::ARRAY_MAP : AvroDecode::ARRAY;
      node.children.push_back(
        Plan(type.children[0].second, utf8_validation, ascii));
      break;
    case AvroKind::MAP:
      node.decode = AvroDecode::MAP;
      node.children.push_back(
        Plan(type.children[1].second, utf8_validation, ascii));
      break;
    case AvroKind::UNION:
      node.decode = type.union_child_map.size() >= 2 ? AvroDecode::UNION
                                                     : AvroDecode::NULLABLE;
      irs::containers::ReserveMore(node.children, type.children.size());
      irs::containers::ReserveMore(node.members, type.children.size());
      for (idx_t i = 0; i < type.children.size(); i++) {
        node.children.push_back(
          Plan(type.children[i].second, utf8_validation, ascii));
        auto member = type.union_child_map.find(i);
        node.members.push_back(member == type.union_child_map.end()
                                 ? DConstants::INVALID_INDEX
                                 : member->second.GetIndex());
      }
      break;
  }
  node.strings =
    node.decode == AvroDecode::STRING || node.decode == AvroDecode::BYTES ||
    node.decode == AvroDecode::FIXED || node.decode == AvroDecode::MAP;
  for (auto& child : node.children) {
    node.strings = node.strings || child.strings;
  }
  node.fast = node.decode == AvroDecode::STRING &&
                  utf8_validation != Utf8Validation::STRICT_UTF8
                ? AvroFast::NONE
                : FastOf(node.decode);
  if (node.decode == AvroDecode::NULLABLE && node.children.size() == 2) {
    const idx_t value = node.members[0] == DConstants::INVALID_INDEX ? 1 : 0;
    const idx_t null = 1 - value;
    if (node.members[value] != DConstants::INVALID_INDEX &&
        node.children[null].decode == AvroDecode::NULL_VALUE &&
        node.children[value].fast != AvroFast::NONE) {
      node.fast = node.children[value].fast;
      node.null_byte = static_cast<uint8_t>(
        EncodingUtil::ZigZagEncode(static_cast<int64_t>(null)));
      node.value_byte = static_cast<uint8_t>(
        EncodingUtil::ZigZagEncode(static_cast<int64_t>(value)));
    }
  }
  return node;
}

static std::shared_ptr<CSVBufferManager> OpenAvroFile(
  ClientContext& context, const OpenFileInfo& file) {
  CSVReaderOptions options;
  const bool cached = CachingFileSystem::ShouldCacheFile(file.path) &&
                      (FileSystem::IsRemoteFile(file.path) ||
                       !FileSystem::GetFileSystem(context).IsPipe(file.path));
  const auto caching =
    cached ? CachingMode::ALWAYS_CACHE : CachingMode::CACHE_REMOTE_ONLY;
  return CSVBufferManager::Open(
    context, options, file, false,
    CSVFileHandle::OpenFile(context, file, options, caching));
}

AvroSource::AvroSource(ClientContext& context, OpenFileInfo file_p)
  : ScanFile(context, file_p, OpenAvroFile(context, file_p)) {
  auto& allocator = BufferAllocator::Get(context);
  idx_t want = HEADER_READ_BYTES;
  while (true) {
    auto buffer = allocator.Allocate(want);
    const idx_t got = Rows().ReadFully(char_ptr_cast(buffer.get()), want, 0);
    if (AvroParseHeader(const_char_ptr_cast(buffer.get()), got, header)) {
      skipped = header.size;
      return;
    }
    if (got < want) {
      if (got < AVRO_MAGIC_SIZE) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Incorrect Avro container file magic number"));
      }
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Avro file \"", file.path, "\" ends inside its header"));
    }
    want *= 2;
  }
}

AvroReaderGlobal::AvroReaderGlobal(ClientContext& context_p,
                                   std::shared_ptr<AvroSource> source_p,
                                   const AvroType& root,
                                   AvroReaderColumns columns_p)
  : context(context_p),
    source(std::move(source_p)),
    columns(std::move(columns_p)) {
  const AvroType* record = &root;
  if (root.kind == AvroKind::UNION && root.union_child_map.size() == 1) {
    record_branch = root.union_child_map.begin()->first;
    record = &root.children[record_branch].second;
  }
  if (record->duckdb_type.id() == LogicalTypeId::STRUCT) {
    if (record != &root) {
      root_union = std::make_unique<AvroNode>(
        AvroNode::Plan(root, columns.utf8_validation, false));
    }
    irs::containers::ReserveMore(fields, record->children.size());
    for (auto& child : record->children) {
      fields.push_back(
        AvroField{AvroNode::Plan(child.second, columns.utf8_validation, false),
                  AvroNode::Plan(child.second, columns.utf8_validation, true)});
    }
  } else {
    fields.push_back(
      AvroField{AvroNode::Plan(root, columns.utf8_validation, false),
                AvroNode::Plan(root, columns.utf8_validation, true)});
  }
  std::vector<bool> filtered;
  const bool has_filters =
    columns.filters && columns.filters->FilterCount() > 0;
  if (columns.filters) {
    for (auto& entry : *columns.filters) {
      const auto column = entry.GetIndex().GetIndex();
      if (column >= filtered.size()) {
        filtered.resize(column + 1, false);
      }
      filtered[column] = true;
    }
  }
  for (auto& read : columns.reads) {
    auto& field = fields[read.file_column];
    field.output = read.output_column;
    ascii_blocks = ascii_blocks || ValidatesUtf8(field.node);
    const bool filter =
      read.output_column < filtered.size() && filtered[read.output_column];
    if (has_filters && !filter) {
      field.role = AvroFieldRole::DEFER;
      field.deferred = deferred++;
      if (read.output_column >= deferred_outputs.size()) {
        deferred_outputs.resize(read.output_column + 1, false);
      }
      deferred_outputs[read.output_column] = true;
    } else {
      field.role = AvroFieldRole::DECODE;
    }
    walk = true;
  }
  const auto& header = source->header;
  idx_t range_bytes = DConstants::INVALID_INDEX;
  if (source->Stream()) {
    stream_bytes = RowInput::StreamBytes(source->HostStream());
    if (TaskScheduler::QueryThreads(context) > 1) {
      range_bytes = stream_bytes;
    }
  } else if (TaskScheduler::QueryThreads(context) > 1) {
    range_bytes = RowRanges::RangeBytes(source->Size(),
                                        TaskScheduler::QueryThreads(context));
  }
  ranges =
    std::make_unique<RowRanges>(BufferAllocator::Get(context), source->Rows(),
                                header.size, source->Size(), range_bytes);
  ranges->path = source->Path();
  if (!source->Stream() && ranges->RangeCount() > 1) {
    chain_first.resize(ranges->RangeCount(), DConstants::INVALID_INDEX);
    chain_end.resize(ranges->RangeCount(), DConstants::INVALID_INDEX);
  }
}

idx_t AvroReaderGlobal::FinishBlocks(idx_t range, idx_t first_block,
                                     idx_t blocks_end) {
  ranges->Finish(range);
  if (chain_first.empty()) {
    return DConstants::INVALID_INDEX;
  }
  absl::MutexLock guard(chain_lock);
  chain_first[range] = first_block;
  chain_end[range] = blocks_end;
  if (++chain_finished < chain_first.size()) {
    return DConstants::INVALID_INDEX;
  }
  idx_t expected = ranges->start;
  for (idx_t i = 0; i < chain_first.size(); i++) {
    if (chain_first[i] == DConstants::INVALID_INDEX) {
      continue;
    }
    if (chain_first[i] != expected) {
      return expected;
    }
    expected = chain_end[i];
  }
  return expected == ranges->Size() ? DConstants::INVALID_INDEX : expected;
}

idx_t AvroReaderGlobal::MaxThreads() const {
  return ranges->MaxThreads(context);
}

AvroReader::AvroReader(AvroReaderGlobal& global_p)
  : global(global_p),
    header(global_p.source->header),
    window(*global_p.ranges),
    decompressor(BufferAllocator::Get(global_p.context)) {
  pushed_filters.Initialize(global.context, global.columns.filters);
  positions.resize(global.deferred * STANDARD_VECTOR_SIZE);
  targets.resize(global.fields.size());
}

AvroReader::~AvroReader() {
  if (claimed && !loaded && global.ranges->Intake()) {
    global.ranges->FailIntake();
  }
}

bool AvroReader::Park(TableFunctionInput& input) {
  return claimed && !loaded && !intake && global.ranges->Intake() &&
         global.ranges->Park(range, input);
}

bool AvroReader::Claim() {
  claimed = false;
  if (!global.Claim(range)) {
    return false;
  }
  claimed = true;
  loaded = false;
  return true;
}

idx_t AvroReader::Ensure(idx_t from, idx_t to) {
  if (global.ranges->Intake() && !window.Parted()) {
    return window.read_to;
  }
  while (window.read_to < to && window.read_to < global.ranges->Size()) {
    const idx_t before = window.read_to;
    const idx_t ahead = range_end > window.read_to
                          ? std::min(READ_BYTES, range_end - window.read_to)
                          : 0;
    window.Read(from, std::max(to - window.read_to, ahead));
    if (window.read_to == before) {
      break;
    }
  }
  return window.read_to;
}

void AvroReader::Load(optional_ptr<TableFunctionInput> input) {
  auto& ranges = *global.ranges;
  block_left = 0;
  cursor = nullptr;
  block_end = nullptr;
  first_block = DConstants::INVALID_INDEX;
  blocks_end = DConstants::INVALID_INDEX;
  if (ranges.Intake()) {
    LoadIntake(input);
    return;
  }
  loaded = true;
  const idx_t begin = ranges.RangeBegin(range);
  range_end = ranges.RangeEnd(range);
  if (begin == ranges.start) {
    window.Start(begin, true);
    next_block = begin;
    searching = false;
    return;
  }
  window.Start(begin - AVRO_SYNC_SIZE, true);
  sync_from = begin - AVRO_SYNC_SIZE;
  searching = true;
  if (!FindSync(next_block)) {
    next_block = range_end;
  }
}

void AvroReader::LoadIntake(optional_ptr<TableFunctionInput> input) {
  if (!intake) {
    intake.emplace(window);
    if (!intake->Read(range, global.stream_bytes)) {
      intake.reset();
      claimed = false;
      return;
    }
  }
  const auto turn = intake->Claim(input);
  if (turn == RowTurn::PARKED) {
    return;
  }
  absl::Cleanup done_intake = [this] { intake.reset(); };
  loaded = true;
  if (turn == RowTurn::ENDED) {
    claimed = false;
    return;
  }
  const idx_t begin = intake->claim.begin;
  const idx_t read_to = window.Parted() ? window.PartsEnd() : window.read_to;
  idx_t end = CutBlocks(begin);
  if (read_to >= global.ranges->Size()) {
    end = read_to;
  } else if (end == begin) {
    intake->CarryOn(RowSearch());
    global.Finish(range);
    claimed = false;
    return;
  }
  intake->Cut(end);
  next_block = begin;
  range_end = end;
  searching = false;
}

idx_t AvroReader::CutBlocks(idx_t begin) const {
  const bool parted = window.Parted();
  const idx_t read_to = parted ? window.PartsEnd() : window.read_to;
  char head[2 * AVRO_MAX_VARINT_SIZE];
  char sync[AVRO_SYNC_SIZE];
  idx_t end = begin;
  while (end < read_to) {
    const char* start = head;
    const char* limit = head;
    if (parted) {
      const idx_t copied = std::min<idx_t>(sizeof(head), read_to - end);
      memset(head, 0, sizeof(head));
      window.Copy(end, copied, head);
      limit = head + copied;
    } else {
      start = At(end);
      limit = At(read_to);
    }
    const char* pos = start;
    int64_t count;
    int64_t size;
    if (!AvroReadBlockHeader(pos, limit, count, size)) {
      return end;
    }
    if (count < 0 || size < 0) {
      return read_to;
    }
    const idx_t data_start = end + static_cast<idx_t>(pos - start);
    const auto length = static_cast<idx_t>(size);
    if (length > read_to - data_start ||
        read_to - data_start - length < AVRO_SYNC_SIZE) {
      return end;
    }
    end = data_start + length + AVRO_SYNC_SIZE;
    const char* marker = sync;
    if (parted) {
      window.Copy(end - AVRO_SYNC_SIZE, AVRO_SYNC_SIZE, sync);
    } else {
      marker = At(end - AVRO_SYNC_SIZE);
    }
    if (memcmp(marker, header.sync, AVRO_SYNC_SIZE) != 0) {
      return end;
    }
  }
  return end;
}

bool AvroReader::FindSync(idx_t& position) {
  D_ASSERT(range_end > global.ranges->start);
  const idx_t last = range_end - AVRO_SYNC_SIZE;
  while (sync_from < last) {
    const idx_t available =
      Ensure(sync_from, std::min(sync_from + READ_BYTES, range_end));
    if (available < sync_from + AVRO_SYNC_SIZE) {
      return false;
    }
    const idx_t stop = std::min(available - AVRO_SYNC_SIZE + 1, last);
    const char* base = At(sync_from);
    const idx_t span = stop - sync_from;
    for (idx_t i = 0; i < span;) {
      auto candidate =
        static_cast<const char*>(memchr(base + i, header.sync[0], span - i));
      if (!candidate) {
        break;
      }
      i = static_cast<idx_t>(candidate - base);
      if (memcmp(candidate, header.sync, AVRO_SYNC_SIZE) == 0) {
        position = sync_from + i + AVRO_SYNC_SIZE;
        sync_from += i + 1;
        return true;
      }
      i++;
    }
    sync_from = stop;
    if (available >= global.ranges->Size()) {
      return false;
    }
  }
  return false;
}

bool AvroReader::ParseBlock(idx_t start, int64_t& count, idx_t& data_start,
                            idx_t& size) {
  const idx_t available =
    Ensure(KeepFrom(start), start + 2 * AVRO_MAX_VARINT_SIZE);
  if (available <= start) {
    return false;
  }
  const char* begin = At(start);
  const char* pos = begin;
  const char* limit = At(available);
  int64_t raw_size;
  if (!AvroReadBlockHeader(pos, limit, count, raw_size) || count < 0 ||
      raw_size < 0) {
    return false;
  }
  data_start = start + static_cast<idx_t>(pos - begin);
  size = static_cast<idx_t>(raw_size);
  if (size > global.ranges->Size() - data_start ||
      global.ranges->Size() - data_start - size < AVRO_SYNC_SIZE) {
    return false;
  }
  const idx_t sync_end = data_start + size + AVRO_SYNC_SIZE;
  if (Ensure(KeepFrom(start), sync_end) < sync_end) {
    return false;
  }
  return memcmp(At(data_start + size), header.sync, AVRO_SYNC_SIZE) == 0;
}

std::shared_ptr<RowBytes> AvroReader::PoolBuffer() {
  for (auto& entry : pool) {
    if (entry.use_count() == 1) {
      return entry;
    }
  }
  pool.push_back(std::make_shared<RowBytes>());
  return pool.back();
}

void AvroReader::Pin(const std::shared_ptr<RowBytes>& bytes) {
  if (pins.empty() || pins.back() != bytes) {
    pins.push_back(bytes);
  }
}

void AvroReader::OpenBlock(idx_t data_start, idx_t size) {
  InstallBlock(At(data_start), size, window.bytes);
}

void AvroReader::InstallBlock(const char* data, idx_t size,
                              std::shared_ptr<RowBytes> source) {
  if (header.codec) {
    auto buffer = PoolBuffer();
    const idx_t length =
      decompressor.Decompress(*header.codec, data, size, buffer->owned);
    buffer->data = const_char_ptr_cast(buffer->owned.get());
    buffer->size = length;
    buffer->capacity = buffer->owned.GetSize();
    data = buffer->data;
    size = length;
    source = std::move(buffer);
  }
  cursor = data;
  block_end = data + size;
  block_ascii = global.ascii_blocks && irs::utf8_utils::IsAscii(data, size);
  block_bytes = std::move(source);
  Pin(block_bytes);
}

bool AvroReader::NextBlock() {
  while (true) {
    if (next_block >= range_end || next_block >= global.ranges->Size()) {
      return false;
    }
    int64_t count;
    idx_t data_start;
    idx_t size;
    if (!ParseBlock(next_block, count, data_start, size)) {
      if (next_block >= global.ranges->Size()) {
        return false;
      }
      if (searching) {
        if (!FindSync(next_block)) {
          next_block = range_end;
        }
        continue;
      }
      block_offset = next_block;
      ThrowCorrupt(
        "a block is truncated or does not end with the file's sync marker");
    }
    searching = false;
    block_offset = next_block;
    next_block = data_start + size + AVRO_SYNC_SIZE;
    if (first_block == DConstants::INVALID_INDEX) {
      first_block = block_offset;
    }
    blocks_end = next_block;
    global.source->Consume(next_block - block_offset);
    if (count == 0) {
      continue;
    }
    block_left = static_cast<idx_t>(count);
    record_index = 0;
    if (global.walk) {
      try {
        OpenBlock(data_start, size);
      } catch (const irs::BadCopyFileFormat& error) {
        ThrowCorrupt(error.Message());
      }
    }
    return true;
  }
}

void AvroReader::ThrowCorrupt(const std::string& detail) const {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("Avro file \"", global.source->Path(),
                          "\" is corrupt at the block at offset ", block_offset,
                          ": ", detail));
}

bool AvroReader::RootBranch(const char*& pos, const char* end) {
  if (!global.root_union) {
    return true;
  }
  const idx_t branch = ReadBranch(*global.root_union, pos, end);
  if (branch == global.record_branch) {
    return true;
  }
  Skip(global.root_union->children[branch], pos, end);
  return false;
}

void AvroReader::Walk(idx_t first, idx_t count, DataChunk& output) {
  const char* pos = cursor;
  const char* end = block_end;
  for (idx_t row = first; row < first + count; row++) {
    row_ends[row] = end;
    if (!RootBranch(pos, end)) {
      for (auto& field : global.fields) {
        if (field.role == AvroFieldRole::DECODE) {
          SetNull(output.data[field.output], row);
        } else if (field.role == AvroFieldRole::DEFER) {
          positions[field.deferred * STANDARD_VECTOR_SIZE + row] = nullptr;
        }
      }
      continue;
    }
    for (idx_t f = 0; f < global.fields.size(); f++) {
      auto& field = global.fields[f];
      switch (field.role) {
        case AvroFieldRole::SKIP:
          SkipFast(field.node, pos, end);
          break;
        case AvroFieldRole::DECODE:
          DecodeFast(block_ascii ? field.ascii_node : field.node, pos, end,
                     targets[f], row);
          break;
        case AvroFieldRole::DEFER:
          positions[field.deferred * STANDARD_VECTOR_SIZE + row] = pos;
          SkipFast(field.node, pos, end);
          break;
      }
    }
  }
  cursor = pos;
}

void AvroReader::Target(DataChunk& output, const AvroField& field) {
  auto& target = targets[&field - global.fields.data()];
  target.vector = &output.data[field.output];
  target.data = FlatVector::GetDataMutableUnsafe(*target.vector);
  target.validity = &FlatVector::ValidityMutable(*target.vector);
}

idx_t AvroReader::Fill(DataChunk& output) {
  const bool numbered =
    global.columns.file_row_number != DConstants::INVALID_INDEX;
  for (auto& field : global.fields) {
    if (field.role == AvroFieldRole::DECODE) {
      Target(output, field);
    }
  }
  idx_t rows = 0;
  while (rows < STANDARD_VECTOR_SIZE) {
    if (block_left == 0 && !NextBlock()) {
      break;
    }
    const idx_t take = std::min(block_left, STANDARD_VECTOR_SIZE - rows);
    if (global.walk) {
      try {
        Walk(rows, take, output);
      } catch (const irs::BadCopyFileFormat& error) {
        ThrowCorrupt(error.Message());
      }
    }
    if (numbered) {
      if (block_offset >= MAX_BLOCK_OFFSET ||
          record_index + take > (idx_t(1) << RECORD_INDEX_BITS)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG(
            "Avro file \"", global.source->Path(), "\" has a block at offset ",
            block_offset,
            " that file_row_number cannot address: blocks must start below ",
            MAX_BLOCK_OFFSET, " and hold at most ",
            idx_t(1) << RECORD_INDEX_BITS, " records"));
      }
      const auto base = static_cast<int64_t>(block_offset << RECORD_INDEX_BITS);
      for (idx_t i = 0; i < take; i++) {
        identities[rows + i] = base + static_cast<int64_t>(record_index + i);
      }
    }
    rows += take;
    block_left -= take;
    record_index += take;
    if (block_left == 0 && global.walk && cursor != block_end) {
      ThrowCorrupt("the records of a block do not fill its data");
    }
  }
  return rows;
}

idx_t AvroReader::ApplyFilters(DataChunk& output, idx_t rows, bool lookup) {
  const auto approved = pushed_filters.Scan(output, rows);
  if (approved == rows) {
    return rows;
  }
  pushed_filters.SliceRest(output, approved, [&](idx_t column) {
    return column == global.columns.file_row_number ||
           (lookup && column < global.deferred_outputs.size() &&
            global.deferred_outputs[column]);
  });
  return approved;
}

idx_t AvroReader::Complete(DataChunk& output, idx_t rows) {
  for (auto& field : global.fields) {
    if (field.role != AvroFieldRole::SKIP && field.node.strings) {
      HoldStrings(output.data[field.output], pins);
    }
  }
  const idx_t numbers_column = global.columns.file_row_number;
  if (numbers_column != DConstants::INVALID_INDEX) {
    auto numbers =
      FlatVector::Writer<int64_t>(output.data[numbers_column], rows);
    for (idx_t i = 0; i < rows; i++) {
      numbers.WriteValue(identities[i]);
    }
  }
  output.SetChildCardinality(rows);
  idx_t count = rows;
  if (!pushed_filters.Empty()) {
    count = ApplyFilters(output, rows, false);
    if (count == 0) {
      return 0;
    }
  }
  const bool all = count == rows;
  if (global.deferred) {
    try {
      for (auto& field : global.fields) {
        if (field.role != AvroFieldRole::DEFER) {
          continue;
        }
        Target(output, field);
        auto& target = targets[&field - global.fields.data()];
        auto base = positions.data() + field.deferred * STANDARD_VECTOR_SIZE;
        for (idx_t i = 0; i < count; i++) {
          const idx_t row = all ? i : pushed_filters.Rows().get_index(i);
          const char* pos = base[row];
          if (!pos) {
            SetNull(*target.vector, i);
            continue;
          }
          DecodeFast(field.node, pos, row_ends[row], target, i);
        }
      }
    } catch (const irs::BadCopyFileFormat& error) {
      ThrowCorrupt(error.Message());
    }
  }
  output.SetChildCardinality(count);
  return count;
}

idx_t AvroReader::Scan(DataChunk& output,
                       optional_ptr<TableFunctionInput> input) {
  absl::Cleanup fail = [&] { global.ranges->FailIntake(); };
  const idx_t rows = ScanBlocks(output, input);
  std::move(fail).Cancel();
  return rows;
}

idx_t AvroReader::ScanBlocks(DataChunk& output,
                             optional_ptr<TableFunctionInput> input) {
  D_ASSERT(claimed);
  while (true) {
    output.Reset();
    pins.clear();
    if (!loaded) {
      Load(input);
      if (!claimed || !loaded) {
        return 0;
      }
    } else if (block_left != 0 && block_bytes) {
      Pin(block_bytes);
    }
    const idx_t rows = Fill(output);
    if (rows == 0) {
      block_bytes.reset();
      pins.clear();
      window.DropParts();
      const idx_t gap = global.FinishBlocks(range, first_block, blocks_end);
      claimed = false;
      if (gap != DConstants::INVALID_INDEX) {
        block_offset = gap;
        ThrowCorrupt(
          "a block is truncated or does not end with the file's sync marker");
      }
      return 0;
    }
    const idx_t count = Complete(output, rows);
    if (count != 0) {
      return count;
    }
  }
}

bool AvroReader::LookupBlock(RowLookup& lookup, idx_t block, idx_t& records) {
  if (block < global.ranges->start) {
    return false;
  }
  const auto found = lookup.Find(block, block, ROW_LOOKUP_BYTES);
  if (!found.IsValid()) {
    return false;
  }
  const idx_t base = found.GetIndex();
  if (lookup.End() - base < 2 * AVRO_MAX_VARINT_SIZE && !lookup.Eof()) {
    lookup.Extend(ROW_LOOKUP_BYTES);
  }
  const char* begin = lookup.At(base);
  const char* pos = begin;
  const char* limit = begin + (lookup.End() - base);
  int64_t count;
  int64_t size;
  if (!AvroReadBlockHeader(pos, limit, count, size) || count < 0 || size < 0) {
    return false;
  }
  const auto data_offset = static_cast<idx_t>(pos - begin);
  const idx_t length = static_cast<idx_t>(size);
  const idx_t total = data_offset + length + AVRO_SYNC_SIZE;
  while (lookup.End() - base < total && !lookup.Eof()) {
    lookup.Extend(total - (lookup.End() - base));
  }
  if (lookup.End() - base < total) {
    return false;
  }
  const char* data = lookup.At(base + data_offset);
  if (memcmp(data + length, header.sync, AVRO_SYNC_SIZE) != 0) {
    return false;
  }
  InstallBlock(data, length, lookup.bytes);
  block_offset = block;
  records = static_cast<idx_t>(count);
  return true;
}

idx_t AvroReader::Lookup(std::span<const int64_t> rows,
                         std::span<idx_t> survivors, DataChunk& output) {
  D_ASSERT(global.columns.file_row_number == DConstants::INVALID_INDEX);
  output.Reset();
  pins.clear();
  if (!row_lookup) {
    row_lookup = std::make_unique<RowLookup>(*global.ranges);
  }
  auto& lookup = *row_lookup;
  constexpr idx_t record_mask = (idx_t(1) << RECORD_INDEX_BITS) - 1;
  idx_t current = DConstants::INVALID_INDEX;
  idx_t records = 0;
  idx_t next_record = 0;
  idx_t found = 0;
  for (idx_t i = 0; i < rows.size(); i++) {
    if (rows[i] < 0) {
      continue;
    }
    const auto row = static_cast<idx_t>(rows[i]);
    const idx_t block = row >> RECORD_INDEX_BITS;
    const idx_t index = row & record_mask;
    if (block != current || index < next_record) {
      current = DConstants::INVALID_INDEX;
      try {
        if (!LookupBlock(lookup, block, records)) {
          continue;
        }
      } catch (const irs::BadCopyFileFormat& error) {
        block_offset = block;
        ThrowCorrupt(error.Message());
      }
      current = block;
      next_record = 0;
    }
    if (index >= records) {
      continue;
    }
    try {
      for (; next_record < index; next_record++) {
        if (RootBranch(cursor, block_end)) {
          for (auto& field : global.fields) {
            SkipFast(field.node, cursor, block_end);
          }
        }
      }
      const bool present = RootBranch(cursor, block_end);
      for (auto& field : global.fields) {
        if (field.role == AvroFieldRole::SKIP) {
          if (present) {
            SkipFast(field.node, cursor, block_end);
          }
        } else if (present) {
          Decode(block_ascii ? field.ascii_node : field.node, cursor, block_end,
                 output.data[field.output], found);
        } else {
          SetNull(output.data[field.output], found);
        }
      }
    } catch (const irs::BadCopyFileFormat& error) {
      ThrowCorrupt(error.Message());
    }
    next_record++;
    survivors[found] = i;
    found++;
  }
  for (auto& field : global.fields) {
    if (field.role != AvroFieldRole::SKIP && field.node.strings) {
      HoldStrings(output.data[field.output], pins);
    }
  }
  output.SetChildCardinality(found);
  if (!pushed_filters.Empty() && found != 0) {
    const idx_t approved = ApplyFilters(output, found, true);
    if (approved != found) {
      pushed_filters.Remap(survivors, approved);
    }
    found = approved;
    output.SetChildCardinality(found);
  }
  return found;
}

}  // namespace duckdb
