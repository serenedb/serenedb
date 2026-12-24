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
#include <utility>
#include <vector>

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
  for (const auto& [scope, force_external] :
       std::vector<std::pair<std::string_view, bool>>{
         {"SESSION", false},
         {"GLOBAL", false},
         {"SESSION", true},
         {"GLOBAL", true},
       }) {
    SCOPED_TRACE(absl::StrCat(scope, " ", force_external));
    auto db = tests::NewInstance();
    duckdb::Connection connection{db};
    auto& context = *connection.context;
    Execute(connection, absl::StrCat("SET ", scope, " memory_limit='64MiB'"));
    Execute(
      connection,
      absl::StrCat("SET temp_directory='",
                   (test_dir() / "temporary_memory_minimum").string(), "'"));
    absl::Cleanup clear = [] { TestEnv::ClearFaultPoints(); };
    if (force_external && !TestEnv::ArmFaultPoint("force_external")) {
      GTEST_SKIP() << "built without fault injection";
    }

    auto state = duckdb::TemporaryMemoryManager::Register(context);
    state->SetMinimumReservation(96 * kMiB);
    state->SetRemainingSizeAndUpdateReservation(context, 128 * kMiB);
    EXPECT_EQ(state->GetReservation(), 96 * kMiB);

    auto other = duckdb::TemporaryMemoryManager::Register(context);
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

TEST_F(TemporaryMemoryManagerTest, ASessionLimitCapsOnlyTheStatesOfItsSession) {
  auto db = tests::NewInstance();
  duckdb::Connection limited{db};
  duckdb::Connection other{db};
  Execute(other, "SET GLOBAL memory_limit='1GiB'");
  Execute(other, absl::StrCat(
                   "SET temp_directory='",
                   (test_dir() / "temporary_memory_session").string(), "'"));
  Execute(limited, "SET memory_limit='64MiB'");

  auto first = duckdb::TemporaryMemoryManager::Register(*limited.context);
  EXPECT_LE(first->GetMinimumReservation(), 4 * kMiB);
  first->SetRemainingSizeAndUpdateReservation(*limited.context, 48 * kMiB);
  EXPECT_EQ(first->GetReservation(), 48 * kMiB);
  auto second = duckdb::TemporaryMemoryManager::Register(*limited.context);
  second->SetRemainingSizeAndUpdateReservation(*limited.context, 48 * kMiB);
  EXPECT_LT(second->GetReservation(), 16 * kMiB);

  auto free = duckdb::TemporaryMemoryManager::Register(*other.context);
  free->SetRemainingSizeAndUpdateReservation(*other.context, 256 * kMiB);
  EXPECT_EQ(free->GetReservation(), 256 * kMiB);

  Execute(limited, "SET memory_limit='4GiB'");
  second->SetRemainingSizeAndUpdateReservation(*limited.context, 2048 * kMiB);
  EXPECT_LT(second->GetReservation(), 1024 * kMiB);
}

TEST_F(TemporaryMemoryManagerTest, OperatorLimitAppliesWhenBothBudgetsAreFull) {
  auto db = tests::NewInstance();
  duckdb::Connection connection{db};
  Execute(connection,
          absl::StrCat("SET temp_directory='",
                       (test_dir() / "operator_limit").string(), "'"));
  Execute(connection, "SET GLOBAL memory_limit='64MiB'");
  Execute(connection, "SET memory_limit='64MiB'");
  Execute(connection, "SET operator_memory_limit='8MiB'");

  auto& context = *connection.context;
  auto state = duckdb::TemporaryMemoryManager::Register(context);
  state->SetRemainingSizeAndUpdateReservation(context, 128 * kMiB);
  EXPECT_EQ(state->GetReservation(), 8 * kMiB);
}

TEST_F(TemporaryMemoryManagerTest, DoesNotLimitStatesWithoutTemporaryStorage) {
  auto db = tests::NewInstance();
  duckdb::Connection connection{db};
  auto& context = *connection.context;
  Execute(connection, "SET memory_limit='64MiB'");
  Execute(connection, "SET temp_directory=''");

  auto state = duckdb::TemporaryMemoryManager::Register(context);
  state->SetRemainingSizeAndUpdateReservation(context, 128 * kMiB);
  EXPECT_EQ(state->GetReservation(), 128 * kMiB);
}
