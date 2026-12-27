////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/logical_type_info.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/logical_type_info/enum_type_info.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/common/string_map_set.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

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
  if (lhs == nullptr || rhs == nullptr) {
    return true;
  }

  // Both are not null, so we can compare them
  D_ASSERT(lhs != nullptr && rhs != nullptr);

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

LogicalTypeInfo::LogicalTypeInfo(const LogicalTypeInfo& other)
  : type(other.type), nested_levels(other.nested_levels) {
  other.CopyBaseInfo(*this);
}

void LogicalTypeInfo::NestAbove(const LogicalType& child) {
  nested_levels =
    std::max(nested_levels, child.GetTypeInfo().nested_levels + 1);
  StackDepth::CheckLevels(nested_levels);
}

std::unique_ptr<LogicalTypeInfo> LogicalTypeInfo::Copy() const {
  return std::unique_ptr<LogicalTypeInfo>(new LogicalTypeInfo(*this));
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
  const bool is_stored = !sdb::catalog::IsBuiltin(oid);
  if (!is_stored &&
      !ExtensionTypeInfo::Equals(extension_info, other.extension_info)) {
    return false;
  }
  if (HasNoEqualityParameters(type) && HasNoEqualityParameters(other.type)) {
    return true;
  }
  if (type != other.type) {
    return false;
  }
  return (is_stored && type == LogicalTypeInfoType::ENUM_TYPE_INFO) ||
         EqualsInternal(&other);
}

bool LogicalTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  // Do nothing
  return true;
}

//===--------------------------------------------------------------------===//
// Decimal Type Info
//===--------------------------------------------------------------------===//
DecimalTypeInfo::DecimalTypeInfo()
  : LogicalTypeInfo(LogicalTypeInfoType::DECIMAL_TYPE_INFO) {}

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

std::unique_ptr<LogicalTypeInfo> DecimalTypeInfo::Copy() const {
  return std::make_unique<DecimalTypeInfo>(*this);
}

//===--------------------------------------------------------------------===//
// String Type Info
//===--------------------------------------------------------------------===//
StringTypeInfo::StringTypeInfo()
  : LogicalTypeInfo(LogicalTypeInfoType::STRING_TYPE_INFO) {}

StringTypeInfo::StringTypeInfo(std::string collation_p)
  : LogicalTypeInfo(LogicalTypeInfoType::STRING_TYPE_INFO),
    collation(std::move(collation_p)) {}

bool StringTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  // collation info has no impact on equality
  return true;
}

std::unique_ptr<LogicalTypeInfo> StringTypeInfo::Copy() const {
  return std::make_unique<StringTypeInfo>(*this);
}

//===--------------------------------------------------------------------===//
// List Type Info
//===--------------------------------------------------------------------===//
ListTypeInfo::ListTypeInfo(LogicalType child_type_p)
  : LogicalTypeInfo(LogicalTypeInfoType::LIST_TYPE_INFO),
    child_type(std::move(child_type_p)) {
  NestAbove(child_type);
}

bool ListTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  auto& other = downCast<ListTypeInfo>(*other_p);
  return child_type == other.child_type;
}

std::unique_ptr<LogicalTypeInfo> ListTypeInfo::Copy() const {
  return std::make_unique<ListTypeInfo>(*this);
}

//===--------------------------------------------------------------------===//
// Struct Type Info
//===--------------------------------------------------------------------===//
StructTypeInfo::StructTypeInfo(child_list_t<LogicalType> child_types_p)
  : LogicalTypeInfo(LogicalTypeInfoType::STRUCT_TYPE_INFO),
    child_types(std::move(child_types_p)) {
  for (auto& child : child_types) {
    NestAbove(child.second);
  }
}

bool StructTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  auto& other = downCast<StructTypeInfo>(*other_p);
  return child_types == other.child_types;
}

std::unique_ptr<LogicalTypeInfo> StructTypeInfo::Copy() const {
  return std::make_unique<StructTypeInfo>(*this);
}

//===--------------------------------------------------------------------===//
// User Type Info
//===--------------------------------------------------------------------===//
void UnboundTypeInfo::Serialize(Serializer& serializer) const {
  LogicalTypeInfo::Serialize(serializer);
  serializer.WritePropertyWithDefault<std::unique_ptr<ParsedExpression>>(
    204, "expr", expr);
}

std::unique_ptr<LogicalTypeInfo> UnboundTypeInfo::Deserialize(
  Deserializer& deserializer) {
  auto result = std::unique_ptr<UnboundTypeInfo>(new UnboundTypeInfo());

  deserializer.ReadPropertyWithDefault<std::unique_ptr<ParsedExpression>>(
    204, "expr", result->expr);
  return std::move(result);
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
    throw InternalException(absl::StrCat("Enum size must be lower than ",
                                         std::numeric_limits<uint32_t>::max()));
  }
}

EnumTypeInfo::EnumTypeInfo(const Vector& values_insert_order_p,
                           idx_t dict_size_p)
  : LogicalTypeInfo(LogicalTypeInfoType::ENUM_TYPE_INFO),
    values_insert_order(Vector::Ref(values_insert_order_p)),
    dict_type(EnumDictType::VECTOR_DICT),
    dict_size(dict_size_p) {}

const EnumDictType& EnumTypeInfo::GetEnumDictType() const { return dict_type; }

const Vector& EnumTypeInfo::GetValuesInsertOrder() const {
  return values_insert_order;
}

const idx_t& EnumTypeInfo::GetDictSize() const { return dict_size; }

std::unique_ptr<LogicalTypeInfo> EnumTypeInfo::CreateTypeInfo(
  const Vector& ordered_data, idx_t size) {
  auto enum_internal_type = EnumTypeInfo::DictType(size);
  switch (enum_internal_type) {
    case PhysicalType::UINT8:
      return std::make_unique<EnumTypeInfoTemplated<uint8_t>>(ordered_data,
                                                              size);
    case PhysicalType::UINT16:
      return std::make_unique<EnumTypeInfoTemplated<uint16_t>>(ordered_data,
                                                               size);
    case PhysicalType::UINT32:
      return std::make_unique<EnumTypeInfoTemplated<uint32_t>>(ordered_data,
                                                               size);
    default:
      throw InternalException("Invalid Physical Type for ENUMs");
  }
}

LogicalType EnumTypeInfo::CreateType(const Vector& ordered_data, idx_t size) {
  return LogicalType(LogicalTypeId::ENUM, CreateTypeInfo(ordered_data, size));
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
  switch (type.InternalType()) {
    case PhysicalType::UINT8:
      return TemplatedGetPos(
        downCast<EnumTypeInfoTemplated<uint8_t>>(info).GetValues(), key);
    case PhysicalType::UINT16:
      return TemplatedGetPos(
        downCast<EnumTypeInfoTemplated<uint16_t>>(info).GetValues(), key);
    case PhysicalType::UINT32:
      return TemplatedGetPos(
        downCast<EnumTypeInfoTemplated<uint32_t>>(info).GetValues(), key);
    default:
      throw InternalException(
        "ENUM can only have unsigned integers (except UINT64) as physical "
        "types");
  }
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
    throw SerializationException(
      "Corrupted enum: enum size %llu exceeds maximum %llu", values_count,
      static_cast<idx_t>(std::numeric_limits<uint32_t>::max()));
  }
  auto enum_internal_type = EnumTypeInfo::DictType(values_count);
  switch (enum_internal_type) {
    case PhysicalType::UINT8:
      return EnumTypeInfoTemplated<uint8_t>::Deserialize(
        deserializer, NumericCast<uint32_t>(values_count));
    case PhysicalType::UINT16:
      return EnumTypeInfoTemplated<uint16_t>::Deserialize(
        deserializer, NumericCast<uint32_t>(values_count));
    case PhysicalType::UINT32:
      return EnumTypeInfoTemplated<uint32_t>::Deserialize(
        deserializer, NumericCast<uint32_t>(values_count));
    default:
      throw InternalException("Invalid Physical Type for ENUMs");
  }
}

// Equalities are only used in enums with different catalog entries
bool EnumTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  auto& other = downCast<EnumTypeInfo>(*other_p);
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
}

std::unique_ptr<LogicalTypeInfo> EnumTypeInfo::Copy() const {
  auto result = [&] {
    switch (DictType(dict_size)) {
      case PhysicalType::UINT8:
        return downCast<EnumTypeInfoTemplated<uint8_t>>(*this).Share();
      case PhysicalType::UINT16:
        return downCast<EnumTypeInfoTemplated<uint16_t>>(*this).Share();
      case PhysicalType::UINT32:
        return downCast<EnumTypeInfoTemplated<uint32_t>>(*this).Share();
      default:
        throw InternalException("Invalid Physical Type for ENUMs");
    }
  }();
  CopyBaseInfo(*result);
  return result;
}

//===--------------------------------------------------------------------===//
// ArrayTypeInfo
//===--------------------------------------------------------------------===//

ArrayTypeInfo::ArrayTypeInfo(LogicalType child_type_p, uint32_t size_p)
  : LogicalTypeInfo(LogicalTypeInfoType::ARRAY_TYPE_INFO),
    child_type(std::move(child_type_p)),
    size(size_p) {
  NestAbove(child_type);
}

bool ArrayTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  auto& other = downCast<ArrayTypeInfo>(*other_p);
  return child_type == other.child_type && size == other.size;
}

std::unique_ptr<LogicalTypeInfo> ArrayTypeInfo::Copy() const {
  return std::make_unique<ArrayTypeInfo>(*this);
}

//===--------------------------------------------------------------------===//
// Any Type Info
//===--------------------------------------------------------------------===//
AnyTypeInfo::AnyTypeInfo()
  : LogicalTypeInfo(LogicalTypeInfoType::ANY_TYPE_INFO) {}

AnyTypeInfo::AnyTypeInfo(LogicalType target_type_p, idx_t cast_score_p)
  : LogicalTypeInfo(LogicalTypeInfoType::ANY_TYPE_INFO),
    target_type(std::move(target_type_p)),
    cast_score(cast_score_p) {}

bool AnyTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  auto& other = downCast<AnyTypeInfo>(*other_p);
  return target_type == other.target_type && cast_score == other.cast_score;
}

std::unique_ptr<LogicalTypeInfo> AnyTypeInfo::Copy() const {
  return std::make_unique<AnyTypeInfo>(*this);
}

//===--------------------------------------------------------------------===//
// Integer Literal Type Info
//===--------------------------------------------------------------------===//
IntegerLiteralTypeInfo::IntegerLiteralTypeInfo()
  : LogicalTypeInfo(LogicalTypeInfoType::INTEGER_LITERAL_TYPE_INFO) {}

IntegerLiteralTypeInfo::IntegerLiteralTypeInfo(Value constant_value_p)
  : LogicalTypeInfo(LogicalTypeInfoType::INTEGER_LITERAL_TYPE_INFO),
    constant_value(std::move(constant_value_p)) {
  if (constant_value.IsNull()) {
    throw InternalException("Integer literal cannot be NULL");
  }
}

bool IntegerLiteralTypeInfo::EqualsInternal(
  const LogicalTypeInfo* other_p) const {
  auto& other = downCast<IntegerLiteralTypeInfo>(*other_p);
  return constant_value == other.constant_value;
}

std::unique_ptr<LogicalTypeInfo> IntegerLiteralTypeInfo::Copy() const {
  return std::make_unique<IntegerLiteralTypeInfo>(*this);
}

//===--------------------------------------------------------------------===//
// Template Type Info
//===--------------------------------------------------------------------===//
TemplateTypeInfo::TemplateTypeInfo()
  : LogicalTypeInfo(LogicalTypeInfoType::TEMPLATE_TYPE_INFO) {}

TemplateTypeInfo::TemplateTypeInfo(std::string name_p)
  : LogicalTypeInfo(LogicalTypeInfoType::TEMPLATE_TYPE_INFO),
    template_name(std::move(name_p)) {}

bool TemplateTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  auto& other = downCast<TemplateTypeInfo>(*other_p);
  return template_name == other.template_name;
}

std::unique_ptr<LogicalTypeInfo> TemplateTypeInfo::Copy() const {
  return std::make_unique<TemplateTypeInfo>(*this);
}

//===--------------------------------------------------------------------===//
// Geo Type Info
//===--------------------------------------------------------------------===//
GeoTypeInfo::GeoTypeInfo()
  : LogicalTypeInfo(LogicalTypeInfoType::GEO_TYPE_INFO) {}

bool GeoTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  // No additional info to compare
  const auto& other = downCast<GeoTypeInfo>(*other_p);
  return other.crs.Equals(crs);
}

std::unique_ptr<LogicalTypeInfo> GeoTypeInfo::Copy() const {
  return std::make_unique<GeoTypeInfo>(*this);
}

//===--------------------------------------------------------------------===//
// Unbound Type Info
//===--------------------------------------------------------------------===//
UnboundTypeInfo::UnboundTypeInfo()
  : LogicalTypeInfo(LogicalTypeInfoType::UNBOUND_TYPE_INFO) {}

UnboundTypeInfo::UnboundTypeInfo(std::unique_ptr<ParsedExpression> expr_p)
  : LogicalTypeInfo(LogicalTypeInfoType::UNBOUND_TYPE_INFO),
    expr(std::move(expr_p)) {}

bool UnboundTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  auto& other = downCast<UnboundTypeInfo>(*other_p);
  if (!expr->Equals(*other.expr)) {
    return false;
  }
  return true;
}

std::unique_ptr<LogicalTypeInfo> UnboundTypeInfo::Copy() const {
  auto result = std::make_unique<UnboundTypeInfo>(expr->Copy());
  CopyBaseInfo(*result);
  return std::move(result);
}

}  // namespace duckdb
