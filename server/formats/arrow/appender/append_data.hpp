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

#include <array>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/arrow/appender.hpp"
#include "server/formats/arrow/arrow.hpp"
#include "server/formats/arrow/buffer.hpp"
#include "server/formats/arrow/table_schema.hpp"
#include "server/session/client_properties.hpp"

namespace duckdb {

struct ArrowAppendData;

//===--------------------------------------------------------------------===//
// Arrow append data
//===--------------------------------------------------------------------===//
typedef void (*initialize_t)(ArrowAppendData& result, const LogicalType& type,
                             idx_t capacity);
// append_data: The arrow array we're appending into
// input: The data we're appending
// from: The offset into the input we're scanning
// to: The last index of the input we're scanning
typedef void (*append_vector_t)(ArrowAppendData& append_data,
                                const Vector& input, idx_t from, idx_t to);
typedef void (*finalize_t)(ArrowAppendData& append_data,
                           const LogicalType& type, ArrowArray* result);

// This struct is used to save state for appending a column
// afterwards the ownership is passed to the arrow array, as 'private_data'
// FIXME: we should separate the append state variables from the variables
// required by the ArrowArray into ArrowAppendState
struct ArrowAppendData {
  explicit ArrowAppendData(const ClientProperties& options_p)
    : options(options_p) {
    dictionary.release = nullptr;
    arrow_buffers.resize(3);
  }

 public:
  //! Getters for the Buffers
  ArrowBuffer& GetValidityBuffer() { return arrow_buffers[0]; }

  ArrowBuffer& GetMainBuffer() { return arrow_buffers[1]; }

  ArrowBuffer& GetAuxBuffer() { return arrow_buffers[2]; }

  ArrowBuffer& GetBufferSizeBuffer() {
    //! This is a special case, we resize it if necessary since it's a different
    //! size than set in the constructor
    if (arrow_buffers.size() == 3) {
      arrow_buffers.resize(4);
    }
    return arrow_buffers[3];
  }

 public:
  void AppendValidity(const UnifiedVectorFormat& format, idx_t from, idx_t to);

  //! Append a (child) vector, routing it through the Arrow extension's
  //! duckdb_to_arrow conversion first when one is set. Container appenders must
  //! call this instead of append_vector so nested extension types (e.g.
  //! arrow.bool8 BOOLEAN) get the same conversion the top-level appender
  //! applies, keeping the data layout in sync with the schema declared by
  //! SetArrowFormat.
  void AppendChild(const Vector& input, idx_t from, idx_t to);

  template<typename F>
  void FinalizeChildren(ArrowArray& result, F&& type_of) {
    child_arrays.reserve(child_data.size());
    child_pointers.reserve(child_data.size());
    for (idx_t i = 0; i < child_data.size(); i++) {
      child_arrays.push_back(
        *ArrowAppender::FinalizeChild(type_of(i), std::move(child_data[i])));
      child_pointers.push_back(&child_arrays.back());
    }
    result.children = child_pointers.data();
    result.n_children = NumericCast<int64_t>(child_pointers.size());
  }

 public:
  idx_t row_count = 0;
  idx_t null_count = 0;

  //! function pointers for construction
  initialize_t initialize = nullptr;
  append_vector_t append_vector = nullptr;
  //! Arrow Extension Type information
  std::shared_ptr<ArrowTypeExtensionData> extension_data = nullptr;
  finalize_t finalize = nullptr;

  //! child data (if any)
  std::vector<std::unique_ptr<ArrowAppendData>> child_data;

  //! the arrow array C API data, only set after Finalize
  std::unique_ptr<ArrowArray> array;
  std::array<const void*, 4> buffers = {{nullptr, nullptr, nullptr, nullptr}};
  std::vector<ArrowArray*> child_pointers;
  //! Arrays so the children can be moved
  std::vector<ArrowArray> child_arrays;
  ArrowArray dictionary;

  ClientProperties options;
  //! Offset used to keep data positions when producing a mix of inlined and
  //! not-inlined arrow string views.
  idx_t offset = 0;

 private:
  //! The buffers of the arrow vector
  std::vector<ArrowBuffer> arrow_buffers;
};

}  // namespace duckdb
