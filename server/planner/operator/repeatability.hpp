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

class LogicalOperator;

enum class LogicalOperatorRepeatability : uint8_t {
  REPEATABLE,
  NON_REPEATABLE,
  UNKNOWN,
};

LogicalOperatorRepeatability ClassifyLogicalOperatorRepeatability(
  const LogicalOperator& op);
bool LogicalSubtreeIsRepeatable(const LogicalOperator& op);
bool HasExternalCTEReferences(const LogicalOperator& op);

}  // namespace duckdb
