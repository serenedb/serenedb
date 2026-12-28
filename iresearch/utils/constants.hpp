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

#include <compare>
#include <memory>
#include <string>

#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

class Serializer;
class Deserializer;
class BinarySerializer;
class BinaryDeserializer;
class WriteStream;
class ReadStream;

//! inline std directives that we use frequently
#ifndef DUCKDB_DEBUG_MOVE
using std::move;
#endif

#define IN_MEMORY_PATH ":memory:"

//! Special value used to signify the ROW ID of a table
extern const column_t COLUMN_IDENTIFIER_ROW_ID;
//! Special value used to signify an empty column (used for e.g. COUNT(*))
extern const column_t COLUMN_IDENTIFIER_EMPTY;
//! Special value used to signify the ROW_NUMBER of a table
extern const column_t COLUMN_IDENTIFIER_ROW_NUMBER;
extern const column_t COLUMN_IDENTIFIER_TABLE_OID;
extern const column_t COLUMN_IDENTIFIER_CTID;
extern const column_t COLUMN_IDENTIFIER_XMIN;
extern const column_t COLUMN_IDENTIFIER_XMAX;
extern const column_t COLUMN_IDENTIFIER_CMIN;
extern const column_t COLUMN_IDENTIFIER_CMAX;
extern const column_t VIRTUAL_COLUMN_START;
bool IsVirtualColumn(column_t column_id);

struct DConstants {
  //! The value used to signify an invalid index entry
  static constexpr const idx_t INVALID_INDEX = idx_t(-1);
  //! The total maximum vector size (128GB)
  static constexpr const idx_t MAX_VECTOR_SIZE = 1ULL << 37ULL;
};

struct LogicalIndex {
  explicit LogicalIndex(idx_t index) : index(index) {}

  idx_t index;

  auto operator<=>(const LogicalIndex& rhs) const = default;
  bool IsValid() const { return index != DConstants::INVALID_INDEX; }
  template<typename H>
  friend H AbslHashValue(H state, const LogicalIndex& value) {
    return H::combine(std::move(state), value.index);
  }
};

struct PhysicalIndex {
  explicit PhysicalIndex(idx_t index) : index(index) {}

  idx_t index;

  auto operator<=>(const PhysicalIndex& rhs) const = default;
  bool IsValid() const { return index != DConstants::INVALID_INDEX; }
  template<typename H>
  friend H AbslHashValue(H state, const PhysicalIndex& value) {
    return H::combine(std::move(state), value.index);
  }
};

}  // namespace duckdb
