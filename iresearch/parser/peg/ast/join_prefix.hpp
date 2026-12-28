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

#include "iresearch/common/enums/join_type.hpp"
#include "iresearch/common/enums/joinref_type.hpp"

namespace duckdb {

struct JoinPrefix {
  JoinRefType ref_type;
  JoinType join_type =
    JoinType::INNER;  // Inner is default, unless otherwise explicitly set
};

}  // namespace duckdb
