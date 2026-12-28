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

#include "iresearch/utils/constants.hpp"

namespace duckdb {

enum class MergeActionType : uint8_t {
  MERGE_UPDATE,
  MERGE_DELETE,
  MERGE_INSERT,
  MERGE_DO_NOTHING,
  MERGE_ERROR,
};

enum class MergeActionCondition : uint8_t {
  WHEN_MATCHED,
  WHEN_NOT_MATCHED_BY_SOURCE,
  WHEN_NOT_MATCHED_BY_TARGET,
};

}  // namespace duckdb
