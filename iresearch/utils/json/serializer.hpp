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

#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/json/path.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/serializer/serializer.hpp"

namespace duckdb {

struct JsonSerializer final : Serializer {
 private:
  struct StackFrame {
    JSONBuildValue* val;
    const char* tag;
    bool can_be_omitted;
  };

  // Skip writing property if null
  bool skip_if_null = false;
  // Skip writing property if empty string, empty list or empty map.
  bool skip_if_empty = false;
  JSONBuilder& builder;
  const char* current_tag = nullptr;
  std::vector<StackFrame> stack;
  std::vector<bool> property_can_be_omitted;

  // Get the current json value
  JSONBuildValue* Current() { return stack.back().val; }
  bool CurrentPropertyCanBeOmitted() {
    return !property_can_be_omitted.empty() && property_can_be_omitted.back();
  }

  void AddValue(JSONBuildValue* val, const char* tag);
  // Either adds a value to the current object with the current tag, or appends
  // it to the current array
  void PushValue(JSONBuildValue* val) { AddValue(val, current_tag); }

 public:
  using List = TypedList<JsonSerializer>;
  using Serializer::WriteValue;

  explicit JsonSerializer(JSONBuilder& builder, bool skip_if_null,
                          bool skip_if_empty, bool skip_if_default)
    : skip_if_null(skip_if_null),
      skip_if_empty(skip_if_empty),
      builder(builder),
      stack({StackFrame{builder.Object(), nullptr, false}}) {
    serialize_enum_as_string = true;
    serialize_default_values = !skip_if_default;
  }

  template<typename T>
  static JSONBuildValue* Serialize(T& value, JSONBuilder& builder,
                                   bool skip_if_null, bool skip_if_empty,
                                   bool skip_if_default) {
    JsonSerializer serializer(builder, skip_if_null, skip_if_empty,
                              skip_if_default);
    value.Serialize(serializer);
    return serializer.GetRootObject();
  }

  template<typename T>
  static std::string SerializeToString(T& value) {
    ArenaAllocator arena(Allocator::DefaultAllocator());
    JSONBuilder builder(arena);
    JsonSerializer serializer(builder, false, false, false);
    value.Serialize(serializer);
    JSONStringWriter writer(JSONCommon::WRITE_PRETTY_FLAG);
    writer.Value(*serializer.GetRootObject());
    return writer.ToString();
  }

  JSONBuildValue* GetRootObject() {
    D_ASSERT(stack.size() == 1);  // or we forgot to pop somewhere
    return stack.front().val;
  }

  //===--------------------------------------------------------------------===//
  // Nested Types Hooks
  //===--------------------------------------------------------------------===//
  void OnPropertyBegin(const field_id_t field_id, const char* tag) final;
  void OnPropertyEnd() final { property_can_be_omitted.pop_back(); }
  void OnOptionalPropertyBegin(const field_id_t field_id, const char* tag,
                               bool present) final;
  void OnOptionalPropertyEnd(bool) final { property_can_be_omitted.pop_back(); }

  void OnListBegin(idx_t count) final;
  void OnListEnd() final { stack.pop_back(); }
  void OnObjectBegin() final;
  void OnObjectEnd() final;
  void OnNullableBegin(bool present) final;
  void OnNullableEnd() final {}

  //===--------------------------------------------------------------------===//
  // Primitive Types
  //===--------------------------------------------------------------------===//
  void WriteNull() final;
  void WriteValue(uint8_t value) final {
    PushValue(builder.UnsignedInteger(value));
  }
  void WriteValue(int8_t value) final {
    PushValue(builder.SignedInteger(value));
  }
  void WriteValue(uint16_t value) final {
    PushValue(builder.UnsignedInteger(value));
  }
  void WriteValue(int16_t value) final {
    PushValue(builder.SignedInteger(value));
  }
  void WriteValue(uint32_t value) final {
    PushValue(builder.UnsignedInteger(value));
  }
  void WriteValue(int32_t value) final {
    PushValue(builder.SignedInteger(value));
  }
  void WriteValue(uint64_t value) final {
    PushValue(builder.UnsignedInteger(value));
  }
  void WriteValue(int64_t value) final {
    PushValue(builder.SignedInteger(value));
  }
  void WriteValue(hugeint_t value) final;
  void WriteValue(uhugeint_t value) final;
  void WriteValue(float value) final;
  void WriteValue(double value) final;
  void WriteValue(const string_t value) final;
  void WriteValue(const std::string& value) final;
  void WriteValue(const char* value) final;
  void WriteValue(bool value) final { PushValue(builder.Boolean(value)); }
  void WriteDataPtr(const_data_ptr_t ptr, idx_t count) final;
};

void WriteJSONErrorFields(JSONStringWriter& writer,
                          const irs::pg::SqlErrorData& error);
void WriteJSONError(JSONStringWriter& writer,
                    const irs::pg::SqlErrorData& error);

}  // namespace duckdb
