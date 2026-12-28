////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/types/string_type.hpp"
#include "iresearch/formats/byte_escaper.hpp"
#include "iresearch/function/cast/default_casts.hpp"

namespace duckdb {

struct NestedChildText {
  idx_t (*length)(const string_t& string, bool& needs_quotes);
  idx_t (*write)(void* dest, const string_t& string, bool needs_quotes);
};

struct StructBoundCastData;

struct NestedToVarcharCast {
 public:
  static const ByteSet QUOTE_BYTES;
  static const ByteSet OWN_TEXT_QUOTE_BYTES;

  static void WrapChildCast(BindCastInput& input, const LogicalType& child_type,
                            BoundCastInfo& child_cast);
  static void WrapChildCasts(BindCastInput& input,
                             const child_list_t<LogicalType>& children,
                             StructBoundCastData& data);
};

}  // namespace duckdb
