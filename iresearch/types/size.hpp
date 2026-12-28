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

#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

//! capacity_t indicates how many values a structure can hold
struct capacity_t {
  explicit capacity_t(idx_t val) : val(val) {}

  operator idx_t() const {  // NOLINT: allow implicit conversion
    return val;
  }

 private:
  idx_t val;
};

//! count_t indicates how many values are currently in a structure
struct count_t {
  explicit count_t(idx_t val) : val(val) {}

  operator idx_t() const {  // NOLINT: allow implicit conversion
    return val;
  }

 private:
  idx_t val;
};

}  // namespace duckdb
