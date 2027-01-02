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

#include <utility>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"

namespace duckdb {

class BinarySerializer final : public Serializer {
 public:
  using List = TypedList<BinarySerializer>;
  using Serializer::WriteValue;

  explicit BinarySerializer(WriteStream& stream) : stream(stream) {}

 private:
  struct DebugState {
    irs::containers::FlatHashSet<const char*> seen_field_tags;
    irs::containers::FlatHashSet<field_id_t> seen_field_ids;
    std::vector<std::pair<const char*, field_id_t>> seen_fields;
  };

  void WriteData(const_data_ptr_t buffer, idx_t write_size) {
    stream.WriteData(buffer, write_size);
  }

  template<typename T>
  void Write(T element) {
    static_assert(std::is_trivially_destructible<T>(),
                  "Write element must be trivially destructible");
    WriteData(const_data_ptr_cast(&element), sizeof(T));
  }
  void WriteData(const char* ptr, idx_t write_size) {
    WriteData(const_data_ptr_cast(ptr), write_size);
  }

  template<typename T>
  void VarIntEncode(T value) {
    stream.WriteVarint(value);
  }

 public:
  template<typename T>
  static void Serialize(const T& value, WriteStream& stream) {
    BinarySerializer serializer(stream);
    serializer.OnObjectBegin();
    value.Serialize(serializer);
    serializer.OnObjectEnd();
  }

  void Begin() { OnObjectBegin(); }
  void End() { OnObjectEnd(); }

 public:
  //-------------------------------------------------------------------------
  // Nested Type Hooks
  //-------------------------------------------------------------------------
  // We serialize optional values as a message with a "present" flag, followed
  // by the value.
  void OnPropertyBegin(const field_id_t field_id, const char* tag) final;
  void OnPropertyEnd() final;
  void OnOptionalPropertyBegin(const field_id_t field_id, const char* tag,
                               bool present) final;
  void OnOptionalPropertyEnd(bool present) final;
  void OnListBegin(idx_t count) final { VarIntEncode(count); }
  void OnListEnd() final {}
  void OnObjectBegin() final;
  void OnObjectEnd() final;
  void OnNullableBegin(bool present) final { WriteValue(present); }
  void OnNullableEnd() final {}

  //-------------------------------------------------------------------------
  // Primitive Types
  //-------------------------------------------------------------------------
  void WriteNull() final;
  void WriteValue(char value) final { Write(value); }
  void WriteValue(uint8_t value) final { VarIntEncode(value); }
  void WriteValue(int8_t value) final { VarIntEncode(value); }
  void WriteValue(uint16_t value) final { VarIntEncode(value); }
  void WriteValue(int16_t value) final { VarIntEncode(value); }
  void WriteValue(uint32_t value) final { VarIntEncode(value); }
  void WriteValue(int32_t value) final { VarIntEncode(value); }
  void WriteValue(uint64_t value) final { VarIntEncode(value); }
  void WriteValue(int64_t value) final { VarIntEncode(value); }
  void WriteValue(hugeint_t value) final;
  void WriteValue(uhugeint_t value) final;
  void WriteValue(float value) final { Write(value); }
  void WriteValue(double value) final { Write(value); }
  void WriteValue(const string_t value) final;
  void WriteValue(const std::string& value) final;
  void WriteValue(const char* value) final;
  void WriteValue(bool value) final { Write<uint8_t>(value); }
  void WriteDataPtr(const_data_ptr_t ptr, idx_t count) final;
  optional_ptr<WriteStream> BeginDataParts(idx_t size) final;

 private:
  std::vector<DebugState> debug_stack;
  WriteStream& stream;
};

}  // namespace duckdb
