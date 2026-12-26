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

#include "iresearch/common/constants.hpp"

namespace duckdb {

//! When the retention of a result is settled. FORCED settles it on retained at
//! submission, so producers never wait for a consumer and no stream can be
//! opened on the handle. AUTO leaves the decision to the statement and the
//! consumer
enum class ResultEagerness : uint8_t {
  FORCED,
  AUTO,
};

}  // namespace duckdb
