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

#include <cstdint>
#include <duckdb/common/exception.hpp>
#include <duckdb/common/typedefs.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>

#include "catalog/snapshot.h"
#include "test_alloc.hpp"

namespace sdb::catalog {
namespace {

using Oids = irs::containers::TrackedFlatHashSet<duckdb::idx_t>;

constexpr duckdb::idx_t kOids = duckdb::idx_t{1} << 16;

void Fill(Oids& oids, irs::MemoryArena&) {
  for (duckdb::idx_t oid = 0; oid != kOids; ++oid) {
    oids.insert(oid);
  }
}

TEST(DerivedTest, BuiltValueIsChargedUntilItGoes) {
  const auto base = TrackedMemory();
  {
    Derived<Oids> derived;
    EXPECT_EQ(kOids, derived.Get(Fill).size());
    EXPECT_LE(base + static_cast<int64_t>(kOids * sizeof(duckdb::idx_t)),
              TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(DerivedTest, BuildIsRefusedOverTheLimit) {
  Derived<Oids> derived;
  const MemoryLimit limit{0};
  EXPECT_THROW(derived.Get(Fill), duckdb::OutOfMemoryException);
}

}  // namespace
}  // namespace sdb::catalog
