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

#include <absl/strings/str_cat.h>

#include <cstring>
#include <string>
#include <string_view>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/serializer/byte_cursor.hpp"

namespace duckdb {

//! Thrift's compact protocol read from bytes in memory, without virtual calls:
//! the parquet structs are decoded by parquet_types.cpp, which
//! scripts/codegen/generate_parquet_types.py writes from parquet.thrift
class ThriftCompactReader {
  struct Errors {
    [[noreturn]] [[gnu::noinline]] [[gnu::cold]] static void Throw(
      const char* what) {
      ThriftCompactReader::Throw(what);
    }
  };

 public:
  enum Type : uint8_t {
    STOP = 0x00,
    BOOLEAN_TRUE = 0x01,
    BOOLEAN_FALSE = 0x02,
    BYTE = 0x03,
    I16 = 0x04,
    I32 = 0x05,
    I64 = 0x06,
    DOUBLE = 0x07,
    BINARY = 0x08,
    LIST = 0x09,
    SET = 0x0A,
    MAP = 0x0B,
    STRUCT = 0x0C,
  };

  struct Field {
    int16_t id;
    uint8_t type;
  };

  struct List {
    uint32_t size;
    uint8_t type;
  };

  static constexpr idx_t MAX_DEPTH = 64;

  ThriftCompactReader(const_data_ptr_t data, idx_t size) : cursor(data, size) {}

  idx_t Position() const { return cursor.Position(); }

  //! Whether a read failed for lack of bytes, as it does where a value
  //! continues past them
  bool RanOut() const { return cursor.RanOut(); }

  void BeginStruct() {
    if (depth == MAX_DEPTH) {
      Throw("structs nest too deeply");
    }
    depth++;
  }

  void EndStruct() { depth--; }

  //! The next field of the struct whose last field was last_id; its type is
  //! STOP after the last one
  [[gnu::always_inline]] Field ReadField(int16_t last_id) {
    const auto header = ReadByte();
    Field field;
    field.type = header & 0x0f;
    if (field.type == STOP) {
      field.id = 0;
      return field;
    }
    const auto delta = header >> 4;
    field.id = delta ? static_cast<int16_t>(last_id + delta) : ReadI16();
    return field;
  }

  [[gnu::always_inline]] static bool IsBool(uint8_t type) {
    return type == BOOLEAN_TRUE || type == BOOLEAN_FALSE;
  }

  [[gnu::always_inline]] List ReadList() {
    const auto header = ReadByte();
    List list;
    list.type = header & 0x0f;
    uint64_t size = header >> 4;
    if (size == 15) {
      size = ReadVarint();
    }
    list.size = UnsafeNumericCast<uint32_t>(cursor.CheckCount(size));
    return list;
  }

  [[gnu::always_inline]] int8_t ReadI8() {
    return static_cast<int8_t>(ReadByte());
  }

  [[gnu::always_inline]] int16_t ReadI16() {
    return static_cast<int16_t>(
      EncodingUtil::ZigZagDecode(static_cast<uint32_t>(ReadVarint())));
  }

  [[gnu::always_inline]] int32_t ReadI32() {
    return EncodingUtil::ZigZagDecode(static_cast<uint32_t>(ReadVarint()));
  }

  [[gnu::always_inline]] int64_t ReadI64() {
    return EncodingUtil::ZigZagDecode(ReadVarint());
  }

  double ReadDouble() { return cursor.ReadFixed<double>(); }

  [[gnu::always_inline]] std::string_view ReadBinaryView() {
    return cursor.ReadBytes(ReadVarint());
  }

  //! Skips a value of a type, as a reader does with the fields it does not know
  void Skip(uint8_t type) {
    switch (type) {
      case BOOLEAN_TRUE:
      case BOOLEAN_FALSE:
        return;
      case BYTE:
        ReadByte();
        return;
      case I16:
      case I32:
      case I64:
        cursor.SkipVarint();
        return;
      case DOUBLE:
        cursor.Advance(sizeof(double));
        return;
      case BINARY:
        ReadBinaryView();
        return;
      case LIST:
      case SET: {
        const auto list = ReadList();
        for (uint32_t i = 0; i < list.size; i++) {
          SkipElement(list.type);
        }
        return;
      }
      case MAP: {
        const auto size = ReadVarint();
        if (size == 0) {
          return;
        }
        const auto types = ReadByte();
        cursor.CheckCount(size);
        for (uint64_t i = 0; i < size; i++) {
          SkipElement(types >> 4);
          SkipElement(types & 0x0f);
        }
        return;
      }
      case STRUCT: {
        BeginStruct();
        int16_t last_id = 0;
        while (true) {
          const auto field = ReadField(last_id);
          if (field.type == STOP) {
            break;
          }
          Skip(field.type);
          last_id = field.id;
        }
        EndStruct();
        return;
      }
      default:
        Throw(absl::StrCat("unknown type ", type));
    }
  }

  [[noreturn]] [[gnu::noinline]] [[gnu::cold]] static void Throw(
    std::string_view what) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Invalid Thrift: ", what));
  }

  [[noreturn]] [[gnu::noinline]] [[gnu::cold]] static void ThrowMissing(
    const char* structure, const char* field) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Invalid Thrift: ", structure,
                            " lacks its required field ", field));
  }

  [[noreturn]] [[gnu::noinline]] [[gnu::cold]] static void ThrowEnum(
    const char* enumeration, int32_t value) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Invalid Thrift: ", value, " is not a ", enumeration));
  }

 private:
  //! A boolean element of a list or map is a byte, where a boolean field is its
  //! header
  void SkipElement(uint8_t type) {
    if (IsBool(type)) {
      ReadByte();
      return;
    }
    Skip(type);
  }

  [[gnu::always_inline]] uint8_t ReadByte() { return cursor.ReadByte(); }

  [[gnu::always_inline]] uint64_t ReadVarint() { return cursor.ReadVarint(); }

  ByteCursor<Errors> cursor;
  idx_t depth = 0;
};

}  // namespace duckdb
