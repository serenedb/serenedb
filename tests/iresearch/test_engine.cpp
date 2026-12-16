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

#include <deque>
#include <iresearch/main/connection.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/tracked.hpp>
#include <optional>

#include "app/embedded.h"
#include "test_resources.hpp"

namespace {

std::optional<duckdb::Connection> gEngineConnection;

}  // namespace

duckdb::ClientContext& tests::EngineContext() {
  if (!gEngineConnection) {
    gEngineConnection.emplace(irs::DuckDBEngine::Instance().instance());
  }
  return *gEngineConnection->context;
}

void tests::CloseEngineContext() { gEngineConnection.reset(); }

duckdb::DuckDB tests::NewInstance(duckdb::DBConfig& config) {
  static std::deque<irs::SharedBudget> accounts;
  config.allocator = irs::TrackedAllocator<>{
    accounts.emplace_back(irs::gRootBudget, irs::SharedBudget::kUnlimited)};
  return sdb::app::NewInstance(config);
}

duckdb::DuckDB tests::NewInstance() {
  duckdb::DBConfig config;
  return NewInstance(config);
}
