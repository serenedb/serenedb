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

#include "iresearch/utils/json/deserializer.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/types/blob.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/system/stack_depth.hpp"

namespace duckdb {

template<typename T>
T JsonDeserializer::CheckSignedRange(int64_t value,
                                     const char* type_name) const {
  if (value < int64_t(NumericLimits<T>::Minimum()) ||
      value > int64_t(NumericLimits<T>::Maximum())) {
    ThrowInvalid(absl::StrCat("Value ", value, " is out of range for type '",
                              type_name, "'"));
  }
  return static_cast<T>(value);
}

template<typename T>
T JsonDeserializer::CheckUnsignedRange(uint64_t value,
                                       const char* type_name) const {
  if (value > uint64_t(NumericLimits<T>::Maximum())) {
    ThrowInvalid(absl::StrCat("Value ", value, " is out of range for type '",
                              type_name, "'"));
  }
  return static_cast<T>(value);
}

void JsonDeserializer::ThrowInvalid(const std::string& error) const {
  THROW_SQL_ERROR(
    ERR_CODE(source == JsonDocumentSource::STORAGE ? ERRCODE_DATA_CORRUPTED
                                                   : ERRCODE_SYNTAX_ERROR),
    ERR_MSG(error));
}

void JsonDeserializer::OnPropertyBegin(const field_id_t, const char* tag) {
  current_tag = tag;
}

void JsonDeserializer::OnPropertyEnd() {}

bool JsonDeserializer::OnOptionalPropertyBegin(const field_id_t,
                                               const char* tag) {
  auto& parent = Current();
  auto present = parent.val->Get(tag) != nullptr;
  if (present) {
    current_tag = tag;
  }
  return present;
}

void JsonDeserializer::OnOptionalPropertyEnd(bool) {}

// If inside an object, return the value associated by the current tag (property
// name) If inside an array, return the next element in the sequence
const JSONNode* JsonDeserializer::GetNextValue() {
  auto& parent_val = Current();
  const JSONNode* val;
  if (parent_val.val->type == JSONValueType::OBJECT) {
    val = parent_val.val->Get(current_tag);
    if (!val) {
      ThrowInvalid(absl::StrCat("Expected but did not find property '",
                                current_tag, "' in json object: '",
                                JSONCommon::ValToString(*parent_val.val), "'"));
    }
  } else if (parent_val.val->type == JSONValueType::ARRAY) {
    if (parent_val.remaining_elements == 0) {
      ThrowInvalid(
        absl::StrCat("Expected but did not find another value after exhausting "
                     "json array: '",
                     JSONCommon::ValToString(*parent_val.val), "'"));
    }
    val = parent_val.next_element;
    parent_val.next_element = val->Next();
    parent_val.remaining_elements--;
  } else {
    ThrowInvalid("Cannot get value from non-array/object");
  }
  return val;
}

void JsonDeserializer::ThrowTypeError(const JSONNode* val,
                                      const char* expected) {
  auto actual = JSONTypeDescription(*val);
  auto& parent = Current();
  if (parent.val->type == JSONValueType::OBJECT) {
    ThrowInvalid(absl::StrCat("property '", current_tag, "' expected type '",
                              expected, "', but got type: '", actual, "'"));
  } else if (parent.val->type == JSONValueType::ARRAY) {
    ThrowInvalid(absl::StrCat("Sequence expect child of type '", expected,
                              "', but got type: ", actual));
  } else {
    ThrowInvalid("cannot get nested value from non object or array-type");
  }
}

//===--------------------------------------------------------------------===//
// Nested Types Hooks
//===--------------------------------------------------------------------===//
void JsonDeserializer::OnObjectBegin() {
  StackDepth::Check();
  auto val = GetNextValue();
  if (val->type != JSONValueType::OBJECT) {
    ThrowTypeError(val, "object");
  }
  Push(val);
}

void JsonDeserializer::OnObjectEnd() { stack.pop_back(); }

idx_t JsonDeserializer::OnListBegin() {
  auto val = GetNextValue();
  if (val->type != JSONValueType::ARRAY) {
    ThrowTypeError(val, "array");
  }
  Push(val);
  return val->size;
}

void JsonDeserializer::OnListEnd() { Pop(); }

bool JsonDeserializer::OnNullableBegin() {
  auto& parent_val = Current();
  const auto next_element = parent_val.next_element;
  const auto remaining_elements = parent_val.remaining_elements;
  auto val = GetNextValue();

  // Recover the iterator if we are inside an array
  parent_val.next_element = next_element;
  parent_val.remaining_elements = remaining_elements;

  if (val->type == JSONValueType::JSON_NULL) {
    return false;
  }

  return true;
}

void JsonDeserializer::OnNullableEnd() {}

bool JsonDeserializer::CanDeserializeProperty(const field_id_t,
                                              const char* tag) {
  auto& parent = Current();
  return parent.val->Get(tag) != nullptr;
}

//===--------------------------------------------------------------------===//
// Primitive Types
//===--------------------------------------------------------------------===//
bool JsonDeserializer::ReadBool() {
  auto val = GetNextValue();
  if (val->type != JSONValueType::BOOLEAN) {
    ThrowTypeError(val, "bool");
  }
  return val->boolean;
}

int8_t JsonDeserializer::ReadSignedInt8() {
  auto val = GetNextValue();
  if (!val->IsInteger()) {
    ThrowTypeError(val, "int8_t");
  }
  return CheckSignedRange<int8_t>(val->signed_integer, "int8_t");
}

uint8_t JsonDeserializer::ReadUnsignedInt8() {
  auto val = GetNextValue();
  if (!val->IsUnsignedInteger()) {
    ThrowTypeError(val, "uint8_t");
  }
  return CheckUnsignedRange<uint8_t>(val->unsigned_integer, "uint8_t");
}

int16_t JsonDeserializer::ReadSignedInt16() {
  auto val = GetNextValue();
  if (!val->IsInteger()) {
    ThrowTypeError(val, "int16_t");
  }
  return CheckSignedRange<int16_t>(val->signed_integer, "int16_t");
}

uint16_t JsonDeserializer::ReadUnsignedInt16() {
  auto val = GetNextValue();
  if (!val->IsUnsignedInteger()) {
    ThrowTypeError(val, "uint16_t");
  }
  return CheckUnsignedRange<uint16_t>(val->unsigned_integer, "uint16_t");
}

int32_t JsonDeserializer::ReadSignedInt32() {
  auto val = GetNextValue();
  if (!val->IsInteger()) {
    ThrowTypeError(val, "int32_t");
  }
  return CheckSignedRange<int32_t>(val->signed_integer, "int32_t");
}

uint32_t JsonDeserializer::ReadUnsignedInt32() {
  auto val = GetNextValue();
  if (!val->IsUnsignedInteger()) {
    ThrowTypeError(val, "uint32_t");
  }
  return CheckUnsignedRange<uint32_t>(val->unsigned_integer, "uint32_t");
}

int64_t JsonDeserializer::ReadSignedInt64() {
  auto val = GetNextValue();
  if (!val->IsInteger()) {
    ThrowTypeError(val, "int64_t");
  }
  return val->signed_integer;
}

uint64_t JsonDeserializer::ReadUnsignedInt64() {
  auto val = GetNextValue();
  if (!val->IsUnsignedInteger()) {
    ThrowTypeError(val, "uint64_t");
  }
  return val->unsigned_integer;
}

float JsonDeserializer::ReadFloat() {
  return LossyNumericCast<float>(ReadDouble());
}

double JsonDeserializer::ReadDouble() {
  auto val = GetNextValue();
  if (val->type == JSONValueType::RAW) {
    double res;
    string_t input(val->str, val->size);
    if (!TryCast::Operation<string_t, double>(input, res)) {
      ThrowInvalid(
        absl::StrCat("Expected a floating point number, but got the string ",
                     input.AsView()));
    }
    return res;
  }
  if (val->type != JSONValueType::DOUBLE) {
    ThrowTypeError(val, "double");
  }
  return val->real;
}

std::string JsonDeserializer::ReadString() {
  auto val = GetNextValue();
  if (val->type != JSONValueType::STRING) {
    ThrowTypeError(val, "string");
  }
  return std::string(val->GetString());
}

hugeint_t JsonDeserializer::ReadHugeInt() {
  auto val = GetNextValue();
  if (val->type != JSONValueType::OBJECT) {
    ThrowTypeError(val, "object");
  }
  Push(val);
  hugeint_t result;
  ReadProperty(100, "upper", result.upper);
  ReadProperty(101, "lower", result.lower);
  Pop();
  return result;
}

uhugeint_t JsonDeserializer::ReadUhugeInt() {
  auto val = GetNextValue();
  if (val->type != JSONValueType::OBJECT) {
    ThrowTypeError(val, "object");
  }
  Push(val);
  uhugeint_t result;
  ReadProperty(100, "upper", result.upper);
  ReadProperty(101, "lower", result.lower);
  Pop();
  return result;
}

void JsonDeserializer::ReadDataPtr(data_ptr_t& ptr, idx_t count) {
  auto val = GetNextValue();
  if (val->type != JSONValueType::STRING) {
    ThrowTypeError(val, "string");
  }
  D_ASSERT(val->size == count);
  auto blob = string_t(val->str, val->size);
  Blob::ToString(blob, char_ptr_cast(ptr));
}

}  // namespace duckdb
