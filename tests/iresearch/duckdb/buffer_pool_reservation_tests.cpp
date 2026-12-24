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
#include <iresearch/main/database.hpp>
#include <iresearch/storage/buffer/buffer_pool.hpp>
#include <iresearch/storage/buffer/buffer_pool_reservation.hpp>
#include <utility>

#include "test_resources.hpp"
#include "tests_shared.hpp"

TEST(BufferPoolReservationTest, MoveAssignmentReleasesOldReservation) {
  // A fresh instance isolates the byte counts from other buffer pool users.
  auto db = tests::NewInstance();
  auto& pool = db.instance->GetBufferPool();
  const auto baseline = pool.GetUsedMemory();

  duckdb::BufferPoolReservation first{duckdb::MemoryTag::BASE_TABLE, pool};
  first.Resize(1000);
  EXPECT_EQ(pool.GetUsedMemory(), baseline + 1000);

  duckdb::BufferPoolReservation second{duckdb::MemoryTag::BASE_TABLE, pool};
  second.Resize(500);
  EXPECT_EQ(pool.GetUsedMemory(), baseline + 1500);

  first = std::move(second);
  EXPECT_EQ(first.size, 500);
  EXPECT_EQ(second.size, 0);
  EXPECT_EQ(pool.GetUsedMemory(), baseline + 500);

  first.Resize(0);
  EXPECT_EQ(pool.GetUsedMemory(), baseline);
}
