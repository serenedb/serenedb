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

#include "iresearch/types/logical_type_info.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/types/enum_type_info.hpp"
#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/string_map_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/iterative_delete.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/system/stack_depth.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Extension Type Info
//===--------------------------------------------------------------------===//

bool ExtensionTypeInfo::Equals(optional_ptr<ExtensionTypeInfo> lhs,
                               optional_ptr<ExtensionTypeInfo> rhs) {
  // Either both are null, or both are the same, so they are equal
  if (lhs.get() == rhs.get()) {
    return true;
  }
  // If one is null, then we cant compare them
  if (!lhs || !rhs) {
    return true;
  }

  // Both are not null, so we can compare them
  D_ASSERT(lhs && rhs);

  // Compare modifiers
  const auto& lhs_mods = lhs->modifiers;
  const auto& rhs_mods = rhs->modifiers;
  const auto common_mods = std::min(lhs_mods.size(), rhs_mods.size());
  for (idx_t i = 0; i < common_mods; i++) {
    // If the types are not strictly equal, they are not equal
    auto& lhs_val = lhs_mods[i].value;
    auto& rhs_val = rhs_mods[i].value;

    if (lhs_val.type() != rhs_val.type()) {
      return false;
    }

    // If both are null, its fine
    if (lhs_val.IsNull() && rhs_val.IsNull()) {
      continue;
    }

    // If one is null, the other must be null too
    if (lhs_val.IsNull() != rhs_val.IsNull()) {
      return false;
    }

    if (lhs_val != rhs_val) {
      return false;
    }
  }

  // Properties are optional, so only compare those present in both
  const auto& lhs_props = lhs->properties;
  const auto& rhs_props = rhs->properties;

  for (const auto& kv : lhs_props) {
    auto it = rhs_props.find(kv.first);
    if (it == rhs_props.end()) {
      // Continue
      continue;
    }
    if (kv.second != it->second) {
      // Mismatch!
      return false;
    }
  }

  // All ok!
  return true;
}

//===--------------------------------------------------------------------===//
// Extra Type Info
//===--------------------------------------------------------------------===//
LogicalTypeInfo::LogicalTypeInfo(LogicalTypeInfoType type) noexcept
  : type(type) {}
LogicalTypeInfo::~LogicalTypeInfo() {}

void LogicalTypeInfo::Destroy() const noexcept { DeleteNode(this); }

LogicalTypeInfo::LogicalTypeInfo(const LogicalTypeInfo& other)
  : type(other.type) {
  other.CopyBaseInfo(*this);
}

void LogicalTypeInfo::CopyBaseInfo(LogicalTypeInfo& target) const {
  target.oid = oid;
  target.array_oid = array_oid;
  target.server = server;
  target.is_domain = is_domain;
  target.name = name;
  target.base = base ? std::make_unique<const LogicalType>(*base) : nullptr;
  target.extension_info =
    extension_info ? std::make_unique<ExtensionTypeInfo>(*extension_info)
                   : nullptr;
}

//! Infos that carry no parameters that affect equality - collations do not
//! affect equality
static bool HasNoEqualityParameters(LogicalTypeInfoType type) {
  return type == LogicalTypeInfoType::INVALID_TYPE_INFO ||
         type == LogicalTypeInfoType::STRING_TYPE_INFO ||
         type == LogicalTypeInfoType::GENERIC_TYPE_INFO;
}

bool LogicalTypeInfo::Equals(const LogicalTypeInfo& other) const {
  if (oid != other.oid || server != other.server ||
      (server != 0 && name != other.name)) {
    return false;
  }
  if (sdb::catalog::IsBuiltin(oid) &&
      !ExtensionTypeInfo::Equals(extension_info, other.extension_info)) {
    return false;
  }
  if (HasNoEqualityParameters(type) && HasNoEqualityParameters(other.type)) {
    return true;
  }
  if (type != other.type) {
    return false;
  }
  StackDepth::Check();
  return EqualsInternal(&other);
}

bool LogicalTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  // Do nothing
  return true;
}

//===--------------------------------------------------------------------===//
// Decimal Type Info
//===--------------------------------------------------------------------===//

DecimalTypeInfo::DecimalTypeInfo(uint8_t width_p, uint8_t scale_p)
  : LogicalTypeInfo(LogicalTypeInfoType::DECIMAL_TYPE_INFO),
    width(width_p),
    scale(scale_p) {
  D_ASSERT(width_p >= scale_p);
}

bool DecimalTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  auto& other = downCast<DecimalTypeInfo>(*other_p);
  return width == other.width && scale == other.scale;
}

//===--------------------------------------------------------------------===//
// String Type Info
//===--------------------------------------------------------------------===//

bool StringTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  // collation info has no impact on equality
  return true;
}

//===--------------------------------------------------------------------===//
// List Type Info
//===--------------------------------------------------------------------===//

bool ListTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  auto& other = downCast<ListTypeInfo>(*other_p);
  return child_type == other.child_type;
}

//===--------------------------------------------------------------------===//
// Struct Type Info
//===--------------------------------------------------------------------===//

bool StructTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  auto& other = downCast<StructTypeInfo>(*other_p);
  return child_types == other.child_types;
}

//===--------------------------------------------------------------------===//
// Enum Type Info
//===--------------------------------------------------------------------===//
PhysicalType EnumTypeInfo::DictType(idx_t size) {
  if (size <= std::numeric_limits<uint8_t>::max()) {
    return PhysicalType::UINT8;
  } else if (size <= std::numeric_limits<uint16_t>::max()) {
    return PhysicalType::UINT16;
  } else if (size <= std::numeric_limits<uint32_t>::max()) {
    return PhysicalType::UINT32;
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    ERR_MSG("Enum size must be lower than ",
                            std::numeric_limits<uint32_t>::max()));
  }
}

EnumTypeInfo::EnumTypeInfo(const Vector& values_insert_order_p,
                           idx_t dict_size_p)
  : LogicalTypeInfo(LogicalTypeInfoType::ENUM_TYPE_INFO),
    values_insert_order(Vector::Ref(values_insert_order_p)),
    dict_size(dict_size_p) {}

std::unique_ptr<LogicalTypeInfo> EnumTypeInfo::CreateTypeInfo(
  const Vector& ordered_data, idx_t size) {
  auto enum_internal_type = EnumTypeInfo::DictType(size);
  return irs::Resolve<EnumTypes>(
    enum_internal_type, [&]<typename T> -> std::unique_ptr<LogicalTypeInfo> {
      return std::make_unique<EnumTypeInfoTemplated<T>>(ordered_data, size);
    });
}

template<typename T>
int64_t TemplatedGetPos(const string_map_t<T>& map, const string_t& key) {
  auto it = map.find(key);
  if (it == map.end()) {
    return -1;
  }
  return it->second;
}

int64_t EnumType::GetPos(const LogicalType& type, const string_t& key) {
  auto& info = type.GetTypeInfo();
  return irs::Resolve<EnumTypes>(
    type.InternalType(), [&]<typename T> IRS_FORCE_INLINE {
      return TemplatedGetPos(
        downCast<EnumTypeInfoTemplated<T>>(info).GetValues(), key);
    });
}

string_t EnumType::GetString(const LogicalType& type, idx_t pos) {
  D_ASSERT(pos < EnumType::GetSize(type));
  return FlatVector::GetData<string_t>(
    EnumType::GetValuesInsertOrder(type))[pos];
}

std::unique_ptr<LogicalTypeInfo> EnumTypeInfo::Deserialize(
  Deserializer& deserializer) {
  auto values_count = deserializer.ReadProperty<idx_t>(200, "values_count");
  if (values_count > std::numeric_limits<uint32_t>::max()) {
    deserializer.ThrowInvalid(
      absl::StrCat("Corrupted enum: enum size ", values_count,
                   " exceeds maximum ", std::numeric_limits<uint32_t>::max()));
  }
  auto result = irs::Resolve<EnumTypes>(
    EnumTypeInfo::DictType(values_count),
    [&]<typename T> -> std::unique_ptr<EnumTypeInfo> {
      return EnumTypeInfoTemplated<T>::Deserialize(
        deserializer, NumericCast<uint32_t>(values_count));
    });
  deserializer.ReadPropertyWithDefault<uint32_t>(202, "layout", result->layout);
  return result;
}

bool EnumTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  auto& other = downCast<EnumTypeInfo>(*other_p);
  if (!sdb::catalog::IsBuiltin(oid)) {
    return other.layout == layout;
  }
  return HasLabelsOf(other);
}

bool EnumTypeInfo::HasLabelsOf(const EnumTypeInfo& other) const {
  if (dict_type != other.dict_type) {
    return false;
  }
  D_ASSERT(dict_type == EnumDictType::VECTOR_DICT);
  // We must check if both enums have the same size
  if (other.dict_size != dict_size) {
    return false;
  }
  auto other_vector_ptr =
    FlatVector::GetData<string_t>(other.values_insert_order);
  auto this_vector_ptr = FlatVector::GetData<string_t>(values_insert_order);
  if (other_vector_ptr == this_vector_ptr) {
    return true;
  }

  // Now we must check if all strings are the same
  for (idx_t i = 0; i < dict_size; i++) {
    if (other_vector_ptr[i] != this_vector_ptr[i]) {
      return false;
    }
  }
  return true;
}

void EnumTypeInfo::Serialize(Serializer& serializer) const {
  LogicalTypeInfo::Serialize(serializer);

  // Enums are special in that we serialize their values as a list instead of
  // dumping the whole vector
  auto strings = FlatVector::GetData<string_t>(values_insert_order);
  serializer.WriteProperty(200, "values_count", dict_size);
  serializer.WriteList(
    201, "values", dict_size,
    [&](Serializer::List& list, idx_t i) { list.WriteElement(strings[i]); });
  serializer.WritePropertyWithDefault<uint32_t>(202, "layout", layout);
}

std::unique_ptr<LogicalTypeInfo> EnumTypeInfo::Copy() const {
  auto result = [&] {
    return irs::Resolve<EnumTypes>(DictType(dict_size), [&]<typename T> {
      return downCast<EnumTypeInfoTemplated<T>>(*this).Share();
    });
  }();
  CopyBaseInfo(*result);
  downCast<EnumTypeInfo>(*result).layout = layout;
  return result;
}

//===--------------------------------------------------------------------===//
// ArrayTypeInfo
//===--------------------------------------------------------------------===//

bool ArrayTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  auto& other = downCast<ArrayTypeInfo>(*other_p);
  return child_type == other.child_type && size == other.size;
}

//===--------------------------------------------------------------------===//
// Any Type Info
//===--------------------------------------------------------------------===//

bool AnyTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  auto& other = downCast<AnyTypeInfo>(*other_p);
  return target_type == other.target_type && cast_score == other.cast_score;
}

//===--------------------------------------------------------------------===//
// Integer Literal Type Info
//===--------------------------------------------------------------------===//

IntegerLiteralTypeInfo::IntegerLiteralTypeInfo(Value constant_value_p)
  : LogicalTypeInfo(LogicalTypeInfoType::INTEGER_LITERAL_TYPE_INFO),
    constant_value(std::move(constant_value_p)) {
  if (constant_value.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Integer literal cannot be NULL"));
  }
}

bool IntegerLiteralTypeInfo::EqualsInternal(
  const LogicalTypeInfo* other_p) const {
  auto& other = downCast<IntegerLiteralTypeInfo>(*other_p);
  return constant_value == other.constant_value;
}

//===--------------------------------------------------------------------===//
// Template Type Info
//===--------------------------------------------------------------------===//

bool TemplateTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  auto& other = downCast<TemplateTypeInfo>(*other_p);
  return template_name == other.template_name;
}

//===--------------------------------------------------------------------===//
// Geo Type Info
//===--------------------------------------------------------------------===//

bool GeoTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  // No additional info to compare
  const auto& other = downCast<GeoTypeInfo>(*other_p);
  return other.crs.Equals(crs);
}

}  // namespace duckdb
