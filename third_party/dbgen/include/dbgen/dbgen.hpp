////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "iresearch/runtime/client_context.hpp"
#include "server/function/table/tpc_tables.hpp"

namespace tpch {

struct Benchmark {
  static constexpr const char* kName = "tpch";
  static constexpr const char* kTitle = "TPC-H";
  static constexpr const char* kGenerator = "dbgen";
  static constexpr bool kHasKeys = false;
  static constexpr int kQueries = 22;
  static constexpr double kScales[] = {0.01, 0.1, 1};

  static std::string Query(int number, std::optional<double> sf);
  static std::string_view Answer(int number, double sf);
  static std::unique_ptr<duckdb::TpcGenerator> Start(
    duckdb::ClientContext& context, const duckdb::TpcOptions& options);
};

}  // namespace tpch
