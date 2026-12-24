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

#include <array>
#include <iresearch/common/allocator.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/storage/buffer/buffer_pool.hpp>
#include <iresearch/storage/temporary_memory_manager.hpp>
#include <memory>

#include "test_resources.hpp"
#include "tests_shared.hpp"

namespace {

using duckdb::Allocator;
using duckdb::PrivateAllocatorData;

TEST(AllocatorTest, AllocateAndFreeWithoutDebugInfo) {
  Allocator allocator{Allocator::DefaultAllocate, Allocator::DefaultFree,
                      Allocator::DefaultReallocate,
                      std::make_unique<PrivateAllocatorData>()};
  {
    PrivateAllocatorData detached;
    detached.debug_info.swap(allocator.GetPrivateData()->debug_info);
  }
  ASSERT_FALSE(allocator.GetPrivateData()->debug_info);
  auto* data = allocator.AllocateData(64);
  ASSERT_NE(data, nullptr);
  allocator.FreeData(data, 64);

  auto* existing = Allocator::DefaultAllocate(nullptr, 64);
  ASSERT_NE(existing, nullptr);
  auto* resized = allocator.ReallocateData(existing, 64, 128);
  ASSERT_NE(resized, nullptr);
  allocator.FreeData(resized, 128);
}

class MemoryReservationTest : public TestBase {};

TEST_F(MemoryReservationTest, UpdatesAfterEightyStatesAreForcedToSpill) {
  constexpr duckdb::idx_t kMiB = 1024 * 1024;
  constexpr auto kLimit = 1024 * kMiB;
  constexpr auto kMinimum = 10 * kMiB;
  auto db = tests::NewInstance();
  duckdb::Connection connection{db};
  auto& context = *connection.context;
  const auto result = connection.Query(
    absl::StrCat("SET temp_directory='", (test_dir() / "spill").string(), "'"));
  ASSERT_FALSE(result->HasError()) << result->GetError();
  auto& pool = duckdb::DatabaseInstance::GetDatabase(context).GetBufferPool();
  pool.SetLimit(kLimit, "temporary memory manager test");
  auto& manager = duckdb::TemporaryMemoryManager::Get(context);
  std::array<std::unique_ptr<duckdb::TemporaryMemoryState>, 80> states;
  for (auto& state : states) {
    state = manager.Register(context);
    state->SetMinimumReservation(kMinimum);
    state->SetRemainingSize(kLimit);
  }

  {
    // SereneDB replaced debug_force_external with a fault point. Without fault
    // injection, a pool below the combined minima forces the same reservations.
#ifdef SDB_FAULT_INJECTION
    absl::Cleanup clear = [] { TestEnv::ClearFaultPoints(); };
    ASSERT_TRUE(TestEnv::ArmFaultPoint("force_external"));
#else
    pool.SetLimit(kLimit / 2, "temporary memory manager test");
#endif
    for (auto& state : states) {
      state->UpdateReservation(context);
      EXPECT_EQ(state->GetReservation(), kMinimum);
    }
  }
#ifndef SDB_FAULT_INJECTION
  pool.SetLimit(kLimit, "temporary memory manager test");
#endif
  states.back()->UpdateReservation(context);
  EXPECT_GE(states.back()->GetReservation(), kMinimum);
  EXPECT_LE(states.back()->GetReservation(), kLimit);
}

}  // namespace
