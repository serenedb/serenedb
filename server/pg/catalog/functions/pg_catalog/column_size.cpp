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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cstdint>
#include <iresearch/common/helper.hpp>
#include <iresearch/common/types/bit.hpp>
#include <iresearch/common/types/cast_helpers.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/vector/vector_writer.hpp>
#include <iresearch/inet/inet_ipaddress.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/pg/types/mapping.hpp>
#include <iresearch/pg/types/typmod.hpp>
#include <string_view>

#include "pg/catalog/functions/functions.hpp"
#include "pg/catalog/utils/types.hpp"

using irs::pg::kVarHdrSz;

namespace sdb::pg {
namespace {

constexpr int64_t kShortVarlenaMax = 127;
constexpr int64_t kMaxAlign = 8;
constexpr int64_t kArrayHeaderSize = 16;
constexpr int64_t kArrayDimensionSize = 8;
constexpr int64_t kTupleHeaderSize = 23;
constexpr int64_t kInetHeaderSize = 2;

int64_t Alignment(char align) {
  if (align == 'd') {
    return 8;
  }
  if (align == 'i') {
    return 4;
  }
  return align == 's' ? 2 : 1;
}

int64_t BitmapSize(int64_t items) { return (items + 7) / 8; }

int64_t NumericDatumSize(std::string_view text) {
  if (text.starts_with('-')) {
    text.remove_prefix(1);
  }
  const auto point = std::min(text.find('.'), text.size());
  auto integer = text.substr(0, point);
  auto fraction = text.substr(std::min(point + 1, text.size()));
  integer.remove_prefix(
    std::min(integer.find_first_not_of('0'), integer.size()));
  fraction = fraction.substr(0, fraction.find_last_not_of('0') + 1);
  const auto groups = [](std::string_view digits) {
    return static_cast<int64_t>((digits.size() + 3) / 4);
  };
  int64_t digits = 0;
  if (!integer.empty() && !fraction.empty()) {
    digits = groups(integer) + groups(fraction);
  } else if (!integer.empty()) {
    const auto zeros = integer.size() - 1 - integer.find_last_not_of('0');
    digits = groups(integer) - static_cast<int64_t>(zeros / 4);
  } else if (!fraction.empty()) {
    digits = groups(fraction) -
             static_cast<int64_t>(fraction.find_first_not_of('0') / 4);
  }
  return kVarHdrSz + 2 + 2 * digits;
}

int64_t DatumSize(const duckdb::Value& value);

int64_t ArrayDatumSize(const duckdb::Value& value) {
  int64_t dimensions = 0;
  const auto* element = &value.type();
  while (element->id() == duckdb::LogicalTypeId::LIST ||
         element->id() == duckdb::LogicalTypeId::ARRAY) {
    ++dimensions;
    element = element->id() == duckdb::LogicalTypeId::LIST
                ? &duckdb::ListType::GetChildType(*element)
                : &duckdb::ArrayType::GetChildType(*element);
  }
  const auto alignment = Alignment(DescribeColumnType(*element).align);
  int64_t items = 0;
  int64_t data = 0;
  bool nulls = false;
  const auto visit = [&](this const auto& self, const duckdb::Value& list,
                         int64_t depth) -> void {
    const auto& children = list.type().id() == duckdb::LogicalTypeId::LIST
                             ? duckdb::ListValue::GetChildren(list)
                             : duckdb::ArrayValue::GetChildren(list);
    for (const auto& child : children) {
      if (depth + 1 < dimensions) {
        if (!child.IsNull()) {
          self(child, depth + 1);
        }
        continue;
      }
      ++items;
      if (child.IsNull()) {
        nulls = true;
        continue;
      }
      data = duckdb::AlignValue(data + DatumSize(child), alignment);
    }
  };
  visit(value, 0);
  if (items == 0) {
    return kArrayHeaderSize;
  }
  return duckdb::AlignValue(kArrayHeaderSize +
                              kArrayDimensionSize * dimensions +
                              (nulls ? BitmapSize(items) : 0),
                            kMaxAlign) +
         data;
}

int64_t TupleDatumSize(const duckdb::Value& value) {
  const auto& fields = duckdb::StructValue::GetChildren(value);
  const bool nulls = absl::c_any_of(
    fields, [](const duckdb::Value& field) { return field.IsNull(); });
  auto size = duckdb::AlignValue(
    kTupleHeaderSize +
      (nulls ? BitmapSize(static_cast<int64_t>(fields.size())) : 0),
    kMaxAlign);
  for (const auto& field : fields) {
    if (field.IsNull()) {
      continue;
    }
    const auto column = DescribeColumnType(field.type());
    const auto datum = DatumSize(field);
    if (column.len == -1 && column.storage != 'p' &&
        datum - kVarHdrSz + 1 <= kShortVarlenaMax) {
      size += datum - kVarHdrSz + 1;
    } else {
      size = duckdb::AlignValue(size, Alignment(column.align)) + datum;
    }
  }
  return size;
}

bool IsText(const duckdb::LogicalType& type) {
  return type.id() == duckdb::LogicalTypeId::VARCHAR ||
         type.id() == duckdb::LogicalTypeId::BLOB;
}

int64_t DatumSize(const duckdb::Value& value) {
  const auto& type = value.type();
  if (const auto column = DescribeColumnType(type); column.len > 0) {
    return column.len;
  }
  if (IsText(type)) {
    return kVarHdrSz +
           static_cast<int64_t>(duckdb::StringValue::Get(value).size());
  }
  if (type.id() == duckdb::LogicalTypeId::BIT) {
    const auto bits =
      duckdb::Bit::BitLength(duckdb::string_t{duckdb::StringValue::Get(value)});
    return kVarHdrSz + 4 + static_cast<int64_t>((bits + 7) / 8);
  }
  if (type.id() == duckdb::LogicalTypeId::LIST ||
      type.id() == duckdb::LogicalTypeId::ARRAY) {
    return ArrayDatumSize(value);
  }
  if (irs::pg::IsInetOrCidr(type)) {
    const auto& fields = duckdb::StructValue::GetChildren(value);
    return kVarHdrSz + kInetHeaderSize +
           (fields[0].GetValue<uint8_t>() == INET_IP_ADDRESS_V4 ? 4 : 16);
  }
  if (type.id() == duckdb::LogicalTypeId::STRUCT ||
      type.id() == duckdb::LogicalTypeId::TUPLE) {
    return TupleDatumSize(value);
  }
  if (irs::pg::Type2Oid(type) == irs::pg::kNumeric) {
    return NumericDatumSize(value.ToString());
  }
  return kVarHdrSz + static_cast<int64_t>(value.ToString().size());
}

template<typename T>
int64_t DecimalDatumSize(const duckdb::UnifiedVectorFormat& format,
                         duckdb::idx_t index, uint8_t width, uint8_t scale) {
  const auto value = duckdb::UnifiedVectorFormat::GetData<T>(format)[index];
  char buffer[64];
  const auto length =
    duckdb::DecimalToString::DecimalLength<T>(value, width, scale);
  duckdb::DecimalToString::FormatDecimal<T>(value, width, scale, buffer,
                                            static_cast<duckdb::idx_t>(length));
  return NumericDatumSize({buffer, static_cast<size_t>(length)});
}

int64_t DecimalDatumSize(const duckdb::LogicalType& type,
                         const duckdb::UnifiedVectorFormat& format,
                         duckdb::idx_t index) {
  const auto width = duckdb::DecimalType::GetWidth(type);
  const auto scale = duckdb::DecimalType::GetScale(type);
  switch (type.InternalType()) {
    case duckdb::PhysicalType::INT16:
      return DecimalDatumSize<int16_t>(format, index, width, scale);
    case duckdb::PhysicalType::INT32:
      return DecimalDatumSize<int32_t>(format, index, width, scale);
    case duckdb::PhysicalType::INT64:
      return DecimalDatumSize<int64_t>(format, index, width, scale);
    default:
      return DecimalDatumSize<duckdb::hugeint_t>(format, index, width, scale);
  }
}

int64_t RowDatumSize(duckdb::Vector& input,
                     const duckdb::UnifiedVectorFormat& format,
                     duckdb::idx_t row, duckdb::idx_t index) {
  const auto& type = input.GetType();
  if (IsText(type)) {
    return kVarHdrSz + static_cast<int64_t>(
                         duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(
                           format)[index]
                           .GetSize());
  }
  if (type.id() == duckdb::LogicalTypeId::DECIMAL) {
    return DecimalDatumSize(type, format, index);
  }
  return DatumSize(input.GetValue(row));
}

void ColumnSizeFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                        duckdb::Vector& result) {
  auto& input = args.data[0];
  const auto fixed = DescribeColumnType(input.GetType()).len;
  duckdb::UnifiedVectorFormat format;
  input.ToUnifiedFormat(format);
  auto writer = duckdb::FlatVector::Writer<int32_t>(result, args.size());
  for (duckdb::idx_t row = 0; row < args.size(); ++row) {
    const auto index = format.sel->get_index(row);
    if (!format.validity.RowIsValid(index)) {
      writer.WriteNull();
      continue;
    }
    writer.WriteValue(static_cast<int32_t>(
      fixed > 0 ? fixed : RowDatumSize(input, format, row, index)));
  }
}

}  // namespace

void RegisterColumnSizeFunction(duckdb::BuiltinFunctions& loader) {
  RegisterScalars(loader, {{"pg_column_size",
                            duckdb::ScalarFunction{{duckdb::LogicalType::ANY},
                                                   duckdb::LogicalType::INTEGER,
                                                   ColumnSizeFunction}}});
}

}  // namespace sdb::pg
