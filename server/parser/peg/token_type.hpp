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

enum class TokenType : uint8_t {
  INVALID,
  KEYWORD,
  STRING_LITERAL,
  NUMBER_LITERAL,
  OPERATOR,
  IDENTIFIER,
  COMMENT,
  TERMINATOR,
  CATALOG_NAME,
  SCHEMA_NAME,
  TABLE_NAME,
  TYPE_NAME,
  COLUMN_NAME,
  SCALAR_FUNCTION,
  TABLE_FUNCTION,
  PRAGMA_FUNCTION,
  SETTING_NAME,
  //! Named TOKEN_ERROR (not ERROR) to avoid colliding with the Win32 `ERROR`
  //! macro.
  TOKEN_ERROR,
  //! Sentinel for real end of input -- consumed by EndOfInputMatcher.
  END_OF_INPUT,
  //! Sentinel for cursor position in autocomplete mode -- List/Repeat fire
  //! suggestion walk.
  END_OF_INPUT_AUTOCOMPLETE,
};

}  // namespace duckdb
