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

#include <string>
#include <thread>

#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

class ClientContext;

struct ThreadUtil {
  static void SleepMs(idx_t ms, optional_ptr<ClientContext> context = nullptr);
  static int64_t Preemptions();
  static int64_t CpuNanos();
};

}  // namespace duckdb
