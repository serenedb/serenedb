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

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <iresearch/duckdb.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <string>
#include <thread>

namespace {

TEST(MetaTransactionSnapshot, ShowAllTablesUnderConcurrentCreateDrop) {
  auto& db = irs::DuckDBEngine::Instance().instance();

  const auto deadline =
    std::chrono::steady_clock::now() + std::chrono::seconds(5);

  std::atomic<bool> stop{false};
  std::thread writer([&] {
    duckdb::Connection con{db};
    while (!stop.load(std::memory_order_relaxed)) {
      con.Query("CREATE DATABASE srv_x");
      con.Query("DROP DATABASE IF EXISTS srv_x");
    }
  });

  duckdb::Connection reader{db};
  int errors = 0;
  int reads = 0;
  std::string first_error;
  while (std::chrono::steady_clock::now() < deadline) {
    auto res = reader.Query("SHOW ALL TABLES");
    ++reads;
    if (res->HasError()) {
      ++errors;
      if (first_error.empty()) {
        first_error = res->GetError();
      }
    }
  }

  stop.store(true, std::memory_order_relaxed);
  writer.join();

  EXPECT_GT(reads, 0);
  EXPECT_EQ(errors, 0) << "SHOW ALL TABLES failed " << errors
                       << " times; first error: " << first_error;
}

}  // namespace
