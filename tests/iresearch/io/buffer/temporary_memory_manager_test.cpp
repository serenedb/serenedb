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

#include <memory>
#include <optional>

#include "iresearch/io/buffer/standard_manager.hpp"
#include "iresearch/io/buffer/temporary_memory_manager.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "server/session/connection.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

constexpr duckdb::idx_t kMiB = 1024ULL * 1024ULL;

class TemporaryMemoryManagerTest : public TestBase {
 private:
  const tests::ScopedSetting _limit{"memory_limit", duckdb::Value{"64MiB"}};
};

}  // namespace

TEST_F(TemporaryMemoryManagerTest, PreservesMinimumReservations) {
  std::optional<tests::ScopedSetting> server;
  for (const int round : {0, 1, 2, 3}) {
    SCOPED_TRACE(round);
    const bool force_external = round % 2 == 1;
    duckdb::Connection connection;
    auto& context = *connection.context;
    if (round >= 2) {
      server.emplace("memory_limit", duckdb::Value{"1GiB"});
      connection.Query("SET memory_limit='64MiB'")->ThrowIfError();
    }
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

TEST_F(TemporaryMemoryManagerTest, ASessionLimitCapsOnlyTheStatesOfItsSession) {
  const tests::ScopedSetting server{"memory_limit", duckdb::Value{"1GiB"}};
  duckdb::Connection limited;
  duckdb::Connection other;
  limited.Query("SET memory_limit='64MiB'")->ThrowIfError();

  auto& manager = duckdb::TemporaryMemoryManager::Get(*limited.context);
  auto first = manager.Register(*limited.context);
  EXPECT_LE(first->GetMinimumReservation(), 4 * kMiB);
  first->SetRemainingSizeAndUpdateReservation(*limited.context, 48 * kMiB);
  EXPECT_EQ(first->GetReservation(), 48 * kMiB);
  auto second = manager.Register(*limited.context);
  second->SetRemainingSizeAndUpdateReservation(*limited.context, 48 * kMiB);
  EXPECT_LT(second->GetReservation(), 16 * kMiB);

  auto free = manager.Register(*other.context);
  free->SetRemainingSizeAndUpdateReservation(*other.context, 256 * kMiB);
  EXPECT_EQ(free->GetReservation(), 256 * kMiB);

  limited.Query("SET memory_limit='4GiB'")->ThrowIfError();
  second->SetRemainingSizeAndUpdateReservation(*limited.context, 2048 * kMiB);
  EXPECT_LT(second->GetReservation(), 1024 * kMiB);
}

TEST_F(TemporaryMemoryManagerTest, OperatorLimitAppliesWhenTheSessionIsFull) {
  const tests::ScopedSetting server{"memory_limit", duckdb::Value{"1GiB"}};
  duckdb::Connection connection;
  connection.Query("SET memory_limit='64MiB'")->ThrowIfError();
  connection.Query("SET operator_memory_limit='8MiB'")->ThrowIfError();

  auto& context = *connection.context;
  auto state = duckdb::TemporaryMemoryManager::Get(context).Register(context);
  state->SetRemainingSizeAndUpdateReservation(context, 128 * kMiB);
  EXPECT_EQ(state->GetReservation(), 8 * kMiB);
}

TEST_F(TemporaryMemoryManagerTest, DoesNotLimitStatesWithoutTemporaryStorage) {
  duckdb::Connection connection;
  auto& context = *connection.context;
  context.buffer_manager = std::make_unique<duckdb::StandardBufferManager>("");

  auto state = duckdb::TemporaryMemoryManager::Get(context).Register(context);
  state->SetRemainingSizeAndUpdateReservation(context, 128 * kMiB);
  EXPECT_EQ(state->GetReservation(), 128 * kMiB);
}
