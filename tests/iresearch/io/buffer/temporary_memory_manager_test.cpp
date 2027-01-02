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
}

TEST_F(TemporaryMemoryManagerTest, DoesNotLimitStatesWithoutTemporaryStorage) {
  duckdb::ClientContext context;
  context.buffer_manager = std::make_unique<duckdb::StandardBufferManager>("");

  auto state = duckdb::TemporaryMemoryManager::Get(context).Register(context);
  state->SetRemainingSizeAndUpdateReservation(context, 128 * kMiB);
  EXPECT_EQ(state->GetReservation(), 128 * kMiB);
}

TEST_F(TemporaryMemoryManagerTest, AStateThatLeavesRoomToSpillGetsTheRest) {
  duckdb::ClientContext context;
  duckdb::ClientContext second_session;
  auto& manager = duckdb::TemporaryMemoryManager::Get(context);
  const auto limit = manager.GetMemoryLimit(context);
  const auto ask = [&](const duckdb::optional_idx room) {
    auto state = manager.Register(context);
    if (room.IsValid()) {
      state->SetRoomToSpill(room.GetIndex());
    }
    state->SetRemainingSizeAndUpdateReservation(context, 1024 * kMiB);
    return state->GetReservation();
  };
  for (auto* session : {&context, &second_session}) {
    for (const duckdb::idx_t wanted : {4, 8, 1024}) {
      SCOPED_TRACE(wanted);
      auto other = manager.Register(*session);
      other->SetRemainingSizeAndUpdateReservation(*session, wanted * kMiB);
      const auto fair_share = ask({});
      EXPECT_LE(fair_share, limit / 2);
      EXPECT_EQ(ask(limit), fair_share);
      if (wanted * kMiB >= limit) {
        EXPECT_EQ(ask(0), fair_share);
        continue;
      }
      const auto left = limit - wanted * kMiB;
      EXPECT_GE(ask(0), left / 8 * 7);
      EXPECT_LE(ask(0), left);
      EXPECT_EQ(ask(12 * kMiB), left - 12 * kMiB);
    }
  }
}
