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

#include <bit>
#include <cstdlib>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"

struct ArrowSchema;

namespace duckdb {

struct ArrowBuffer {
  static constexpr const idx_t MINIMUM_SHRINK_SIZE = 4096;

  ArrowBuffer() : dataptr(nullptr), count(0), capacity(0) {}
  ~ArrowBuffer() {
    if (!dataptr) {
      return;
    }
    free(dataptr);
    dataptr = nullptr;
    count = 0;
    capacity = 0;
  }
  // disable copy constructors
  ArrowBuffer(const ArrowBuffer& other) = delete;
  ArrowBuffer& operator=(const ArrowBuffer&) = delete;
  //! enable move constructors
  ArrowBuffer(ArrowBuffer&& other) noexcept : count(0), capacity(0) {
    std::swap(dataptr, other.dataptr);
    std::swap(count, other.count);
    std::swap(capacity, other.capacity);
  }
  ArrowBuffer& operator=(ArrowBuffer&& other) noexcept {
    std::swap(dataptr, other.dataptr);
    std::swap(count, other.count);
    std::swap(capacity, other.capacity);
    return *this;
  }

  void reserve(idx_t bytes) {  // NOLINT
    if (bytes <= capacity && capacity > 1) {
      return;
    }
    auto new_capacity = std::bit_ceil(bytes);
    if (new_capacity <= capacity) {
      return;
    }
    ReserveInternal(new_capacity);
  }

  void resize(idx_t bytes) {  // NOLINT
    reserve(bytes);
    count = bytes;
  }

  void resize(idx_t bytes, data_t value) {  // NOLINT
    reserve(bytes);
    for (idx_t i = count; i < bytes; i++) {
      dataptr[i] = value;
    }
    count = bytes;
  }

  template<typename T>
  void push_back(T value) {
    reserve(sizeof(T) * (count + 1));
    reinterpret_cast<T*>(dataptr)[count] = value;
    count++;
  }

  idx_t size() const {  // NOLINT
    return count;
  }

  data_ptr_t data() {  // NOLINT
    return dataptr;
  }

  template<typename T>
  T* GetData() {
    return reinterpret_cast<T*>(data());
  }

 private:
  void ReserveInternal(idx_t bytes) {
    data_ptr_t new_ptr;
    if (dataptr) {
      new_ptr = data_ptr_cast(realloc(dataptr, bytes));
    } else {
      new_ptr = data_ptr_cast(malloc(bytes));
    }
    if (!new_ptr) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
                      ERR_MSG("ArrowBuffer: failed to allocate ", bytes,
                              " bytes", irs::pg::kOutOfMemoryAdvice));
    }
    dataptr = new_ptr;
    capacity = bytes;
  }

 private:
  data_ptr_t dataptr = nullptr;
  idx_t count = 0;
  idx_t capacity = 0;
};

}  // namespace duckdb
