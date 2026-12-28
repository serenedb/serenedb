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

#include "iresearch/utils/helper.hpp"
#include "server/formats/arrow/arrow.hpp"

//! Here we have the internal duckdb classes that interact with Arrow's Internal
//! Header (i.e., duckdb/commons/arrow.hpp)
namespace duckdb {

class ArrowSchemaWrapper {
 public:
  ArrowSchema arrow_schema;

  ArrowSchemaWrapper() { arrow_schema.release = nullptr; }
  ArrowSchemaWrapper(ArrowSchemaWrapper&& other) noexcept
    : arrow_schema(other.arrow_schema) {
    other.arrow_schema.release = nullptr;
  }
  ArrowSchemaWrapper& operator=(ArrowSchemaWrapper&& other) noexcept {
    if (this != &other) {
      if (arrow_schema.release) {
        arrow_schema.release(&arrow_schema);
      }
      arrow_schema = other.arrow_schema;
      other.arrow_schema.release = nullptr;
    }
    return *this;
  }
  ArrowSchema* get() { return &arrow_schema; }
  const ArrowSchema* get() const { return &arrow_schema; }
  ArrowSchema* operator->() { return &arrow_schema; }
  const ArrowSchema* operator->() const { return &arrow_schema; }
  //! Releases the schema, leaving the wrapper empty
  void reset() {
    if (arrow_schema.release) {
      arrow_schema.release(&arrow_schema);
    }
    arrow_schema.release = nullptr;
  }

  ~ArrowSchemaWrapper();
};
class ArrowArrayWrapper {
 public:
  ArrowArray arrow_array;
  ArrowArrayWrapper() {
    arrow_array.length = 0;
    arrow_array.release = nullptr;
  }
  ArrowArrayWrapper(ArrowArrayWrapper&& other) noexcept
    : arrow_array(other.arrow_array) {
    other.arrow_array.release = nullptr;
  }
  //! Hands the array to the caller, who releases it from then on
  void MoveTo(ArrowArray& out) {
    out = arrow_array;
    arrow_array.release = nullptr;
  }
  ArrowArray* get() { return &arrow_array; }
  const ArrowArray* get() const { return &arrow_array; }
  ArrowArray* operator->() { return &arrow_array; }
  const ArrowArray* operator->() const { return &arrow_array; }
  //! Releases the array, leaving the wrapper empty
  void reset() {
    if (arrow_array.release) {
      arrow_array.release(&arrow_array);
    }
    arrow_array.release = nullptr;
  }
  ArrowArrayWrapper& operator=(ArrowArrayWrapper&& other) noexcept {
    if (this != &other) {
      if (arrow_array.release) {
        arrow_array.release(&arrow_array);
      }
      arrow_array = other.arrow_array;
      other.arrow_array.release = nullptr;
    }
    return *this;
  }
  ~ArrowArrayWrapper();
};

class ArrowArrayStreamWrapper {
 public:
  ArrowArrayStream arrow_array_stream;

 public:
  std::shared_ptr<ArrowArrayWrapper> GetNextChunk();

  const char* GetError();

  virtual ~ArrowArrayStreamWrapper();
  ArrowArrayStreamWrapper() { arrow_array_stream.release = nullptr; }
};

}  // namespace duckdb
