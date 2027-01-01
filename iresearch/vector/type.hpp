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

#include "iresearch/utils/constants.hpp"

namespace duckdb {

enum class VectorType : uint8_t {
  FLAT_VECTOR,        // Flat vectors represent a standard uncompressed vector
  CONSTANT_VECTOR,    // Constant vector represents a single constant
  DICTIONARY_VECTOR,  // Dictionary vector represents a selection vector on top
                      // of another vector
  SEQUENCE_VECTOR,  // Sequence vector represents a sequence with a start point
                    // and an increment
  SHREDDED_VECTOR,  // Shredded variant vector
};

std::string_view VectorTypeToString(VectorType type);

}  // namespace duckdb
