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

#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/buffer/standard_manager.hpp"
#include "iresearch/io/buffer/temporary_memory_manager.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

constexpr duckdb::idx_t kMiB = 1024ULL * 1024ULL;

class TemporaryMemoryManagerTest : public TestBase {
 protected:
  TemporaryMemoryManagerTest() { LimitServer(64 * kMiB); }

  static void LimitServer(duckdb::idx_t bytes) {
    duckdb::BufferPool::Get().SetLimit(bytes, "");
  }
};

}  // namespace

TEST_F(TemporaryMemoryManagerTest, PreservesMinimumReservations) {
  for (const int round : {0, 1, 2, 3}) {
    SCOPED_TRACE(round);
    const bool force_external = round % 2 == 1;
    duckdb::ClientContext context;
    if (round >= 2) {
      LimitServer(1024 * kMiB);
      context.memory->budget.SetLimit(64 * kMiB);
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
  LimitServer(1024 * kMiB);
  duckdb::ClientContext limited;
  duckdb::ClientContext other;
  limited.memory->budget.SetLimit(64 * kMiB);

  auto& manager = duckdb::TemporaryMemoryManager::Get(limited);
  auto first = manager.Register(limited);
  EXPECT_LE(first->GetMinimumReservation(), 4 * kMiB);
  first->SetRemainingSizeAndUpdateReservation(limited, 48 * kMiB);
  EXPECT_EQ(first->GetReservation(), 48 * kMiB);
  auto second = manager.Register(limited);
  second->SetRemainingSizeAndUpdateReservation(limited, 48 * kMiB);
  EXPECT_LT(second->GetReservation(), 16 * kMiB);

  auto free = manager.Register(other);
  free->SetRemainingSizeAndUpdateReservation(other, 256 * kMiB);
  EXPECT_EQ(free->GetReservation(), 256 * kMiB);

  limited.memory->budget.SetLimit(4096 * kMiB);
  second->SetRemainingSizeAndUpdateReservation(limited, 2048 * kMiB);
  EXPECT_LT(second->GetReservation(), 1024 * kMiB);
}

TEST_F(TemporaryMemoryManagerTest, OperatorLimitAppliesWhenTheSessionIsFull) {
  LimitServer(1024 * kMiB);
  duckdb::ClientContext context;
  context.memory->budget.SetLimit(64 * kMiB);
  context.config.operator_memory_limit = 8 * kMiB;

  auto state = duckdb::TemporaryMemoryManager::Get(context).Register(context);
  state->SetRemainingSizeAndUpdateReservation(context, 128 * kMiB);
  EXPECT_EQ(state->GetReservation(), 8 * kMiB);

  LimitServer(64 * kMiB);
  state->SetRemainingSizeAndUpdateReservation(context, 256 * kMiB);
  EXPECT_EQ(state->GetReservation(), 8 * kMiB);
}

TEST_F(TemporaryMemoryManagerTest, AskingForMoreDoesNotGiveLess) {
  duckdb::ClientContext context;
  auto& manager = duckdb::TemporaryMemoryManager::Get(context);
  const auto limit = manager.GetMemoryLimit(context);
  for (const duckdb::idx_t wanted_by_other : {0, 4, 16}) {
    SCOPED_TRACE(wanted_by_other);
    auto other = manager.Register(context);
    other->SetZero();
    if (wanted_by_other != 0) {
      other->AskFor(context, wanted_by_other * kMiB);
      EXPECT_EQ(other->GetReservation(), wanted_by_other * kMiB);
    }
    const auto left = limit - wanted_by_other * kMiB;
    duckdb::idx_t before = 0;
    for (const duckdb::idx_t wanted : {8, 16, 32, 48, 57, 58, 64, 128, 1024}) {
      SCOPED_TRACE(wanted);
      auto state = manager.Register(context);
      EXPECT_EQ(state->AskFor(context, wanted * kMiB), wanted * kMiB <= left);
      EXPECT_GE(state->GetReservation(), before);
      EXPECT_LE(state->GetReservation(), left);
      before = state->GetReservation();
    }
    EXPECT_GE(before, left / 8 * 7);
  }
}

TEST_F(TemporaryMemoryManagerTest, SharesMemoryWithStatesThatAskForAllOfIt) {
  duckdb::ClientContext context;
  auto& manager = duckdb::TemporaryMemoryManager::Get(context);
  auto first = manager.Register(context);
  first->AskFor(context, 8 * kMiB);
  auto second = manager.Register(context);
  second->AskFor(context, 1024 * kMiB);
  const auto before = second->GetReservation();
  first->AskFor(context, 1024 * kMiB);
  EXPECT_GE(first->GetReservation(), 8 * kMiB);
  EXPECT_EQ(second->GetReservation(), before);
  EXPECT_LE(first->GetReservation() + second->GetReservation(),
            manager.GetMemoryLimit(context));
}

TEST_F(TemporaryMemoryManagerTest, DoesNotLimitStatesWithoutTemporaryStorage) {
  duckdb::ClientContext context;
  context.buffer_manager = std::make_unique<duckdb::StandardBufferManager>("");

  auto state = duckdb::TemporaryMemoryManager::Get(context).Register(context);
  state->SetRemainingSizeAndUpdateReservation(context, 128 * kMiB);
  EXPECT_EQ(state->GetReservation(), 128 * kMiB);
  state->AskFor(context, 256 * kMiB);
  EXPECT_EQ(state->GetReservation(), 256 * kMiB);
}
