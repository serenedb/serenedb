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

#pragma once

#include <absl/base/internal/endian.h>

#include <cstring>
#include <string>
#include <string_view>

#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "server/formats/parquet/thrift/compact_reader.hpp"

namespace duckdb {

//! Thrift's compact protocol written into a buffer: the parquet structs are
//! written by parquet_types.cpp, which
//! scripts/codegen/generate_parquet_types.py writes from parquet.thrift
class ThriftCompactWriter {
 public:
  using Type = ThriftCompactReader::Type;

  void BeginStruct() {
    D_ASSERT(depth < ThriftCompactReader::MAX_DEPTH);
    last_ids[depth++] = last_id;
    last_id = 0;
  }

  void EndStruct() {
    Byte(Type::STOP);
    last_id = last_ids[--depth];
  }

  void Field(int16_t id, uint8_t type) {
    const auto delta = id - last_id;
    if (delta > 0 && delta <= 15) {
      Byte(static_cast<uint8_t>(delta << 4 | type));
    } else {
      Byte(type);
      I16(id);
    }
    last_id = id;
  }

  void BoolField(int16_t id, bool value) {
    Field(id, value ? Type::BOOLEAN_TRUE : Type::BOOLEAN_FALSE);
  }

  void List(uint8_t element_type, idx_t size) {
    if (size < 15) {
      Byte(static_cast<uint8_t>(size << 4 | element_type));
      return;
    }
    Byte(static_cast<uint8_t>(0xF0 | element_type));
    Varint(size);
  }

  void I8(int8_t value) { Byte(static_cast<uint8_t>(value)); }
  void I16(int16_t value) {
    Varint(EncodingUtil::ZigZagEncode(static_cast<int32_t>(value)));
  }
  void I32(int32_t value) { Varint(EncodingUtil::ZigZagEncode(value)); }
  void I64(int64_t value) { Varint(EncodingUtil::ZigZagEncode(value)); }
  void Double(double value) {
    value = absl::little_endian::FromHost(value);
    Append(&value, sizeof(value));
  }
  void Binary(std::string_view value) {
    Varint(value.size());
    Append(value.data(), value.size());
  }

  irs::TrackedString Release() { return std::move(bytes); }

 private:
  void Byte(uint8_t value) { bytes.push_back(static_cast<char>(value)); }

  void Varint(uint64_t value) {
    data_t encoded[EncodingUtil::MaxLEB128Size<uint64_t>()];
    Append(encoded, EncodingUtil::EncodeUnsignedLEB128(encoded, value));
  }

  void Append(const void* data, idx_t size) {
    bytes.append(static_cast<const char*>(data), size);
  }

  irs::TrackedString bytes;
  int16_t last_id = 0;
  idx_t depth = 0;
  int16_t last_ids[ThriftCompactReader::MAX_DEPTH];
};

//! The bytes of a struct of parquet_types.h in Thrift's compact protocol
template<typename T>
irs::TrackedString ThriftSerialize(const T& object) {
  ThriftCompactWriter writer;
  ThriftWrite(writer, object);
  return writer.Release();
}

}  // namespace duckdb
