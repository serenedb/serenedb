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

#include "server/parser/tableref/join_ref_type.hpp"
#include "server/planner/operator/join_type.hpp"

namespace duckdb {

struct JoinPrefix {
  JoinRefType ref_type;
  JoinType join_type =
    JoinType::INNER;  // Inner is default, unless otherwise explicitly set
};

}  // namespace duckdb
