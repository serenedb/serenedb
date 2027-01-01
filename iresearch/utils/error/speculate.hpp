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

#include <new>

#include "iresearch/utils/error/sql_exception.hpp"

namespace duckdb {

bool Speculate(auto&& evaluate) {
  try {
    evaluate();
    return true;
  } catch (const irs::InternalError&) {
    return false;
  } catch (const irs::StatementAborted&) {
    throw;
  } catch (const std::bad_alloc&) {
    throw;
  } catch (...) {
    return false;
  }
}

}  // namespace duckdb
