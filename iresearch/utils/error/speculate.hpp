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

#include <exception>

#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/error/exception.hpp"

namespace duckdb {

bool Speculate(auto&& evaluate) {
  try {
    evaluate();
    return true;
  } catch (const std::exception& ex) {
    if (Exception::IsSystemError(ErrorData(ex).Type())) {
      throw;
    }
    return false;
  }
}

}  // namespace duckdb
