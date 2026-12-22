//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/enums/thread_pin_mode.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/constants.hpp"

namespace duckdb {

enum class ThreadPinMode : uint8_t { OFF = 0, ON = 1, AUTO = 2 };

} // namespace duckdb
