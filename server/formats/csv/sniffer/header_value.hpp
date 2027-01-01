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

#include "iresearch/types/string_type.hpp"

namespace duckdb {

struct HeaderValue {
  HeaderValue() : is_null(true) {}
  explicit HeaderValue(const string_t value_p) { value = value_p.AsView(); }
  bool IsNull() { return is_null; }
  bool is_null = false;
  std::string value;
};

}  // namespace duckdb
