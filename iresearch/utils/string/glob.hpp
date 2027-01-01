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

#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

bool Glob(const char* s, idx_t slen, const char* pattern, idx_t plen,
          bool allow_question_mark = true);

}  // namespace duckdb
