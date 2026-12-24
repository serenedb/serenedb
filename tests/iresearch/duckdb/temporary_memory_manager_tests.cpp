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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <iresearch/main/connection.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/storage/temporary_memory_manager.hpp>
#include <string>
#include <string_view>

#include "test_resources.hpp"
#include "tests_shared.hpp"

namespace {

constexpr duckdb::idx_t kMiB = 1024ULL * 1024ULL;

class TemporaryMemoryManagerTest : public TestBase {};

void Execute(duckdb::Connection& connection, std::string_view sql) {
  auto result = connection.Query(std::string{sql});
  EXPECT_FALSE(result->HasError()) << sql << ": " << result->GetError();
}

}  // namespace

TEST_F(TemporaryMemoryManagerTest, PreservesMinimumReservations) {
  for (const bool force_external : {false, true}) {
    SCOPED_TRACE(force_external);
    auto db = tests::NewInstance();
    duckdb::Connection connection{db};
    auto& context = *connection.context;
    Execute(connection, "SET memory_limit='64MiB'");
    Execute(
      connection,
      absl::StrCat("SET temp_directory='",
                   (test_dir() / "temporary_memory_minimum").string(), "'"));
    absl::Cleanup clear = [] { TestEnv::ClearFaultPoints(); };
    if (force_external && !TestEnv::ArmFaultPoint("force_external")) {
      GTEST_SKIP() << "built without fault injection";
    }

    auto& manager = duckdb::TemporaryMemoryManager::Get(context);
    auto state = manager.Register(context);
    state->SetMinimumReservation(96 * kMiB);
    state->SetRemainingSizeAndUpdateReservation(context, 128 * kMiB);
    EXPECT_EQ(state->GetReservation(), 96 * kMiB);

    auto other = manager.Register(context);
    other->SetMinimumReservation(8 * kMiB);
    other->SetRemainingSizeAndUpdateReservation(context, 128 * kMiB);
    EXPECT_EQ(other->GetReservation(), 8 * kMiB);

    state->SetRemainingSizeAndUpdateReservation(context, 80 * kMiB);
    EXPECT_EQ(state->GetReservation(), 80 * kMiB);
    state->SetRemainingSizeAndUpdateReservation(context, 48 * kMiB);
    EXPECT_EQ(state->GetReservation(), 48 * kMiB);
    state->SetZero();
    EXPECT_EQ(state->GetReservation(), 0);
  }
}

TEST_F(TemporaryMemoryManagerTest, DoesNotLimitStatesWithoutTemporaryStorage) {
  auto db = tests::NewInstance();
  duckdb::Connection connection{db};
  auto& context = *connection.context;
  Execute(connection, "SET memory_limit='64MiB'");
  Execute(connection, "SET temp_directory=''");

  auto state = duckdb::TemporaryMemoryManager::Get(context).Register(context);
  state->SetRemainingSizeAndUpdateReservation(context, 128 * kMiB);
  EXPECT_EQ(state->GetReservation(), 128 * kMiB);
}
