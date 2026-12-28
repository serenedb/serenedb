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

//! The write ordering contract exposed by a file handle.
enum class FileWriteMode : uint8_t {
  //! Writes use the file handle's stream position and must execute one at a
  //! time.
  SEQUENTIAL,
  //! Contiguous writes receive logical offsets; the target admits them in order
  //! before backend work may overlap.
  CONCURRENT_SEQUENTIAL,
  //! Independent ranges may be written at arbitrary offsets and in arbitrary
  //! order.
  POSITIONAL,
};

}  // namespace duckdb
