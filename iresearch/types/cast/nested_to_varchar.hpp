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

#include <span>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/containers/small_vector.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"

namespace duckdb {

struct NestedChildText {
  idx_t (*length)(const string_t& string, bool& needs_quotes);
  idx_t (*write)(void* dest, const string_t& string, bool needs_quotes);
};

template<typename T>
class NestedQuoteFlags {
 public:
  std::span<T> ForRow(idx_t length) {
    if (length > _flags.size()) {
      _flags.clear();
      _flags.resize(length, boost::container::default_init);
    }
    return {_flags.data(), length};
  }

 private:
  irs::containers::SmallVector<T, 64> _flags;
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
