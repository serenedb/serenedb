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

#include <absl/functional/function_ref.h>

#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"
#include "iresearch/utils/serializer/read_stream.hpp"

namespace duckdb {

class BinaryDeserializer final : public Deserializer {
 public:
  using List = TypedList<BinaryDeserializer>;
  using Refuse = absl::FunctionRef<void(const std::string& error)>;

  explicit BinaryDeserializer(ReadStream& stream,
                              const Refuse* refuse = nullptr)
    : stream(stream), refuse(refuse) {
    deserialize_enum_from_string = false;
  }

  [[noreturn]] void ThrowInvalid(const std::string& error) const final;

  template<typename T>
  std::unique_ptr<T> Deserialize() {
    OnObjectBegin();
    auto result = T::Deserialize(*this);
    OnObjectEnd();
    D_ASSERT(nesting_level == 0);  // make sure we are at the root level
    return result;
  }

  template<typename T>
  static std::unique_ptr<T> Deserialize(ReadStream& stream) {
    BinaryDeserializer deserializer(stream);
    return deserializer.template Deserialize<T>();
  }

  void Begin() { OnObjectBegin(); }

  void End() {
    OnObjectEnd();
    D_ASSERT(nesting_level == 0);  // make sure we are at the root level
  }

  ReadStream& GetStream() { return stream; }

 private:
  ReadStream& stream;
  const Refuse* refuse;
  idx_t nesting_level = 0;

  // Allow peeking 1 field ahead
  bool has_buffered_field = false;
  field_id_t buffered_field = 0;

 private:
  field_id_t PeekField() {
    if (!has_buffered_field) {
      buffered_field = ReadPrimitive<field_id_t>();
      has_buffered_field = true;
    }
    return buffered_field;
  }
  void ConsumeField() {
    if (!has_buffered_field) {
      buffered_field = ReadPrimitive<field_id_t>();
    } else {
      has_buffered_field = false;
    }
  }
  field_id_t NextField() {
    if (has_buffered_field) {
      has_buffered_field = false;
      return buffered_field;
    }
    return ReadPrimitive<field_id_t>();
  }

  void ReadData(data_ptr_t buffer, idx_t read_size) {
    D_ASSERT(!has_buffered_field);
    stream.ReadData(buffer, read_size);
  }

  template<typename T>
  T ReadPrimitive() {
    T value;
    ReadData(data_ptr_cast(&value), sizeof(T));
    return value;
  }

  template<typename T>
  T VarIntDecode() {
    D_ASSERT(!has_buffered_field);
    return stream.ReadVarint<T>();
  }

 public:
  //===--------------------------------------------------------------------===//
  // Nested Types Hooks
  //===--------------------------------------------------------------------===//
  void OnPropertyBegin(const field_id_t field_id, const char* tag) final;
  void OnPropertyEnd() final {}
  bool OnOptionalPropertyBegin(const field_id_t field_id,
                               const char* tag) final;
  void OnOptionalPropertyEnd(bool present) final {}
  void OnObjectBegin() final;
  void OnObjectEnd() final;
  idx_t OnListBegin() final { return VarIntDecode<idx_t>(); }
  void OnListEnd() final {}
  bool OnNullableBegin() final { return ReadBool(); }
  void OnNullableEnd() final {}

  //===--------------------------------------------------------------------===//
  // Primitive Types
  //===--------------------------------------------------------------------===//
  bool ReadBool() final { return static_cast<bool>(ReadPrimitive<uint8_t>()); }
  char ReadChar() final { return ReadPrimitive<char>(); }
  int8_t ReadSignedInt8() final { return VarIntDecode<int8_t>(); }
  uint8_t ReadUnsignedInt8() final { return VarIntDecode<uint8_t>(); }
  int16_t ReadSignedInt16() final { return VarIntDecode<int16_t>(); }
  uint16_t ReadUnsignedInt16() final { return VarIntDecode<uint16_t>(); }
  int32_t ReadSignedInt32() final { return VarIntDecode<int32_t>(); }
  uint32_t ReadUnsignedInt32() final { return VarIntDecode<uint32_t>(); }
  int64_t ReadSignedInt64() final { return VarIntDecode<int64_t>(); }
  uint64_t ReadUnsignedInt64() final { return VarIntDecode<uint64_t>(); }
  float ReadFloat() final;
  double ReadDouble() final;
  std::string ReadString() final;
  hugeint_t ReadHugeInt() final;
  uhugeint_t ReadUhugeInt() final;
  void ReadDataPtr(data_ptr_t& ptr, idx_t count) final;
};

}  // namespace duckdb
