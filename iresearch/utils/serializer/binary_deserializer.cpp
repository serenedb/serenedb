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

#include "iresearch/utils/serializer/binary_deserializer.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/system/stack_depth.hpp"

namespace duckdb {

void BinaryDeserializer::ThrowInvalid(const std::string& error) const {
  if (refuse) {
    (*refuse)(error);
  }
  Deserializer::ThrowInvalid(error);
}

//-------------------------------------------------------------------------
// Nested Type Hooks
//-------------------------------------------------------------------------
void BinaryDeserializer::OnPropertyBegin(const field_id_t field_id,
                                         const char*) {
  auto field = NextField();
  if (field != field_id) {
    ThrowInvalid(absl::StrCat(
      "Failed to deserialize: field id mismatch, expected: ", field_id,
      ", got: ", field));
  }
}

bool BinaryDeserializer::OnOptionalPropertyBegin(const field_id_t field_id,
                                                 const char* s) {
  auto next_field = PeekField();
  auto present = next_field == field_id;
  if (present) {
    ConsumeField();
  }
  return present;
}

void BinaryDeserializer::OnObjectBegin() {
  StackDepth::Check();
  nesting_level++;
}

void BinaryDeserializer::OnObjectEnd() {
  auto next_field = NextField();
  if (next_field != MESSAGE_TERMINATOR_FIELD_ID) {
    ThrowInvalid(absl::StrCat(
      "Failed to deserialize: expected end of object, but found field id: ",
      next_field));
  }
  nesting_level--;
}

//-------------------------------------------------------------------------
// Primitive Types
//-------------------------------------------------------------------------

float BinaryDeserializer::ReadFloat() {
  auto value = ReadPrimitive<float>();
  return value;
}

double BinaryDeserializer::ReadDouble() {
  auto value = ReadPrimitive<double>();
  return value;
}

std::string BinaryDeserializer::ReadString() {
  auto len = VarIntDecode<uint32_t>();
  if (len == 0) {
    return std::string();
  }
  auto buffer = irs::MakeTrackedArrayForOverwrite<data_t>(len);
  ReadData(buffer.get(), len);
  return std::string(const_char_ptr_cast(buffer.get()), len);
}

hugeint_t BinaryDeserializer::ReadHugeInt() {
  auto upper = VarIntDecode<int64_t>();
  auto lower = VarIntDecode<uint64_t>();
  return hugeint_t(upper, lower);
}

uhugeint_t BinaryDeserializer::ReadUhugeInt() {
  auto upper = VarIntDecode<uint64_t>();
  auto lower = VarIntDecode<uint64_t>();
  return uhugeint_t(upper, lower);
}

void BinaryDeserializer::ReadDataPtr(data_ptr_t& ptr_p, idx_t count) {
  auto len = VarIntDecode<uint64_t>();
  if (len != count) {
    ThrowInvalid(absl::StrCat("Tried to read blob of ", count,
                              " size, but only ", len,
                              " elements are available"));
  }
  ReadData(ptr_p, count);
}

}  // namespace duckdb
