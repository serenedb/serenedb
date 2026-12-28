////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2024-2026 Teague Sterling
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb-markdown/LICENSE
///
/// Copyright holder is Teague Sterling
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/types/logical_type.hpp"
#include "server/function/builtin/loader.hpp"

namespace duckdb {

class MarkdownTypes {
 public:
  //! The MARKDOWN type used by DuckDB (implemented as VARCHAR)
  static LogicalType MarkdownType();

  //! The md_block STRUCT type for unified block/inline element representation
  //! STRUCT(kind VARCHAR, element_type VARCHAR, content VARCHAR, level INTEGER,
  //!        encoding VARCHAR, attributes MAP(VARCHAR, VARCHAR), element_order
  //!        INTEGER)
  //! kind: 'block' or 'inline'
  //! element_type: 'heading', 'paragraph', 'bold', 'link', etc.
  //! Note: Type is defined by md_block_utils extension; we just use the shape
  static LogicalType MdBlockType();

  //! Register the MARKDOWN type and conversion functions
  static void Register(BuiltinFunctions& loader);
};

}  // namespace duckdb
