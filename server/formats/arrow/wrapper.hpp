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

#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/formats/arrow/arrow.hpp"

//! Here we have the internal duckdb classes that interact with Arrow's Internal
//! Header (i.e., duckdb/commons/arrow.hpp)
namespace duckdb {

template<typename T>
void ReleaseArrow(T& value) {
  if (value.release) {
    value.release(&value);
    D_ASSERT(!value.release);
  }
  value.release = nullptr;
}

//! Hands what `from` owns to `to`, which owns nothing
template<typename T>
void MoveArrow(T& from, T& to) {
  to = from;
  from.release = nullptr;
}

class ArrowSchemaWrapper {
 public:
  ArrowSchema arrow_schema;

  ArrowSchemaWrapper() { arrow_schema.release = nullptr; }
  ArrowSchemaWrapper(ArrowSchemaWrapper&& other) noexcept {
    MoveArrow(other.arrow_schema, arrow_schema);
  }
  ArrowSchemaWrapper& operator=(ArrowSchemaWrapper&& other) noexcept {
    if (this != &other) {
      reset();
      MoveArrow(other.arrow_schema, arrow_schema);
    }
    return *this;
  }
  ArrowSchema* get() { return &arrow_schema; }
  const ArrowSchema* get() const { return &arrow_schema; }
  ArrowSchema* operator->() { return &arrow_schema; }
  const ArrowSchema* operator->() const { return &arrow_schema; }
  //! Releases the schema, leaving the wrapper empty
  void reset() { ReleaseArrow(arrow_schema); }

  ~ArrowSchemaWrapper() { reset(); }
};
class ArrowArrayWrapper {
 public:
  ArrowArray arrow_array;
  ArrowArrayWrapper() {
    arrow_array.length = 0;
    arrow_array.release = nullptr;
  }
  ArrowArrayWrapper(ArrowArrayWrapper&& other) noexcept {
    MoveArrow(other.arrow_array, arrow_array);
  }
  //! Hands the array to the caller, who releases it from then on
  void MoveTo(ArrowArray& out) { MoveArrow(arrow_array, out); }
  ArrowArray* get() { return &arrow_array; }
  const ArrowArray* get() const { return &arrow_array; }
  ArrowArray* operator->() { return &arrow_array; }
  const ArrowArray* operator->() const { return &arrow_array; }
  //! Releases the array, leaving the wrapper empty
  void reset() { ReleaseArrow(arrow_array); }
  ArrowArrayWrapper& operator=(ArrowArrayWrapper&& other) noexcept {
    if (this != &other) {
      reset();
      MoveArrow(other.arrow_array, arrow_array);
    }
    return *this;
  }
  ~ArrowArrayWrapper() { reset(); }
};

class ArrowArrayStreamWrapper {
 public:
  ArrowArrayStream arrow_array_stream;

 public:
  std::shared_ptr<ArrowArrayWrapper> GetNextChunk();

  const char* GetError();

  virtual ~ArrowArrayStreamWrapper() { ReleaseArrow(arrow_array_stream); }
  ArrowArrayStreamWrapper() { arrow_array_stream.release = nullptr; }
};

}  // namespace duckdb
