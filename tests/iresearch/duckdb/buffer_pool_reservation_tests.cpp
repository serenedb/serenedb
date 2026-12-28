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

#include <iresearch/common/enums/memory_tag.hpp>
#include <iresearch/storage/buffer/buffer_pool_reservation.hpp>
#include <iresearch/storage/buffer/memory_budget.hpp>
#include <utility>

#include "tests_shared.hpp"

TEST(BufferPoolReservationTest, MoveAssignmentReleasesOldReservation) {
  // A budget of its own isolates the byte counts from other buffer pool users.
  duckdb::SharedBudget budget;

  duckdb::BufferPoolReservation first{&budget, duckdb::MemoryTag::BASE_TABLE};
  first.Resize(1000);
  EXPECT_EQ(budget.Used(), 1000);

  duckdb::BufferPoolReservation second{&budget, duckdb::MemoryTag::BASE_TABLE};
  second.Resize(500);
  EXPECT_EQ(budget.Used(), 1500);

  first = std::move(second);
  EXPECT_EQ(first.Size(), 500);
  EXPECT_EQ(second.Size(), 0);
  EXPECT_EQ(budget.Used(), 500);

  first.Resize(0);
  EXPECT_EQ(budget.Used(), 0);
}
