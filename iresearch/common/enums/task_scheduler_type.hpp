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

enum class TaskSchedulerType : uint8_t {
  REGULAR,
  ASYNC,
  ENUM_SIZE,
};

static constexpr size_t TASK_SCHEDULER_TYPE_COUNT =
  static_cast<size_t>(TaskSchedulerType::ENUM_SIZE);

}  // namespace duckdb
