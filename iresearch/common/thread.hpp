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

#include <string>
#include <thread>

#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/typedefs.hpp"

namespace duckdb {

class ClientContext;

struct ThreadUtil {
  static void SleepMs(idx_t ms, optional_ptr<ClientContext> context = nullptr);
};

}  // namespace duckdb
