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

#include "iresearch/common/common.hpp"

namespace duckdb {

class LogicalOperator;

enum class LogicalOperatorRepeatability : uint8_t {
  REPEATABLE,
  NON_REPEATABLE,
  UNKNOWN,
};

LogicalOperatorRepeatability ClassifyLogicalOperatorRepeatability(
  LogicalOperator& op);
bool LogicalSubtreeIsRepeatable(LogicalOperator& op);
bool HasExternalCTEReferences(const LogicalOperator& op);

}  // namespace duckdb
