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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/json/path.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"

namespace duckdb {

enum class JsonDocumentSource : uint8_t {
  INPUT,
  STORAGE,
};

class JsonDeserializer final : public Deserializer {
 public:
  using List = TypedList<JsonDeserializer>;

  JsonDeserializer(const JSONNode* val, JsonDocumentSource source)
    : source(source) {
    deserialize_enum_from_string = true;
    stack.emplace_back(val);
  }

  [[noreturn]] void ThrowInvalid(const std::string& error) const final;

 private:
  friend class Deserializer;

  template<typename T>
  T CheckSignedRange(int64_t value, const char* type_name) const;
  template<typename T>
  T CheckUnsignedRange(uint64_t value, const char* type_name) const;

  JsonDocumentSource source;

  struct StackFrame {
    const JSONNode* val;
    const JSONNode* next_element;
    idx_t remaining_elements;
    explicit StackFrame(const JSONNode* val)
      : val(val),
        next_element(val->First()),
        remaining_elements(val->type == JSONValueType::ARRAY ? val->size : 0) {}
  };

  const char* current_tag = nullptr;
  std::vector<StackFrame> stack;

  // Get the current json value
  inline StackFrame& Current() { return stack.back(); }

  inline void Push(const JSONNode* val) { stack.emplace_back(val); }
  inline void Pop() { stack.pop_back(); }
  const JSONNode* GetNextValue();

  [[noreturn]] void ThrowTypeError(const JSONNode* val, const char* expected);

  //===--------------------------------------------------------------------===//
  // Nested Types Hooks
  //===--------------------------------------------------------------------===//
  void OnPropertyBegin(const field_id_t field_id, const char* tag) final;
  void OnPropertyEnd() final;
  bool OnOptionalPropertyBegin(const field_id_t field_id,
                               const char* tag) final;
  void OnOptionalPropertyEnd(bool present) final;

  void OnObjectBegin() final;
  void OnObjectEnd() final;
  idx_t OnListBegin() final;
  void OnListEnd() final;
  bool OnNullableBegin() final;
  void OnNullableEnd() final;

  bool CanDeserializeProperty(const field_id_t field_id, const char* tag) final;

  //===--------------------------------------------------------------------===//
  // Primitive Types
  //===--------------------------------------------------------------------===//
  bool ReadBool() final;
  int8_t ReadSignedInt8() final;
  uint8_t ReadUnsignedInt8() final;
  int16_t ReadSignedInt16() final;
  uint16_t ReadUnsignedInt16() final;
  int32_t ReadSignedInt32() final;
  uint32_t ReadUnsignedInt32() final;
  int64_t ReadSignedInt64() final;
  uint64_t ReadUnsignedInt64() final;
  float ReadFloat() final;
  double ReadDouble() final;
  std::string ReadString() final;
  hugeint_t ReadHugeInt() final;
  uhugeint_t ReadUhugeInt() final;
  void ReadDataPtr(data_ptr_t& ptr, idx_t count) final;
};

}  // namespace duckdb
