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

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>

#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

class BinaryWriter {
 public:
  BinaryWriter(char* ptr, char* end) : beg(ptr), end(end), ptr(ptr) {}
  BinaryWriter(char* buffer, const size_t size)
    : BinaryWriter(buffer, buffer + size) {}

  template<typename T>
  void Write(const T& value) {
    static_assert(std::is_trivially_copyable_v<T>,
                  "Type must be trivially copyable");
    CheckSize(sizeof(T));
    memcpy(ptr, &value, sizeof(T));
    ptr += sizeof(T);
  }

  char* Reserve(const size_t size) {
    CheckSize(size);
    char* result = ptr;
    ptr += size;
    return result;
  }

  void Skip(const size_t size, const bool zero = false) {
    CheckSize(size);
    if (zero) {
      memset(ptr, 0, size);
    }
    ptr += size;
  }

  void Copy(const char* buffer, const size_t size) {
    if (!buffer) {
      D_ASSERT(size == 0);
      return;
    }
    if (size == 0) {
      return;
    }

    CheckSize(size);
    memcpy(ptr, buffer, size);
    ptr += size;
  }

  char* GetStart() const { return beg; }

  char* GetEnd() const { return end; }

 private:
  void CheckSize(const size_t size) const {
    if (ptr + size > end) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Buffer overflow"));
    }
  }

  char* beg;
  char* end;
  char* ptr;
};

class BinarySizer {
 public:
  template<typename T>
  void Write(const T&) {
    size += sizeof(T);
  }

  void Copy(const char*, const size_t bytes) { size += bytes; }

  size_t Size() const { return size; }

 private:
  size_t size = 0;
};

}  // namespace duckdb
