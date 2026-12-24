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

#include <array>
#include <cstddef>
#include <iresearch/common/serializer/binary_deserializer.hpp>
#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/common/storage_compatibility.hpp>
#include <iresearch/common/types/hash.hpp>
#include <iresearch/common/types/hyperloglog.hpp>

#include "tests_shared.hpp"

namespace {

using duckdb::Hash;
using duckdb::HyperLogLog;

TEST(HyperLogLogTest, CountsDistinctValuesAndMergesPartitions) {
  HyperLogLog repeated;
  HyperLogLog distinct;
  HyperLogLog whole;
  std::array<HyperLogLog, 16> partitions;
  std::array<HyperLogLog, 16> distinct_partitions;
  for (int i = 0; i < 1'000'000; ++i) {
    repeated.InsertElement(Hash(4));
    const auto unique = Hash(i);
    distinct.InsertElement(unique);
    distinct_partitions[i % distinct_partitions.size()].InsertElement(unique);
    const auto hash = Hash((2 * i + 3) % (i + 3 / 2));
    whole.InsertElement(hash);
    partitions[i % partitions.size()].InsertElement(hash);
  }
  EXPECT_EQ(repeated.Count(), 1);
  const auto count = distinct.Count();
  EXPECT_GT(count, 950'000);
  EXPECT_LT(count, 1'050'000);
  repeated.Merge(distinct);
  const auto merged = repeated.Count();
  EXPECT_GT(merged, 950'000);
  EXPECT_LT(merged, 1'050'000);

  for (size_t i = 1; i < partitions.size(); ++i) {
    partitions[0].Merge(partitions[i]);
    distinct_partitions[0].Merge(distinct_partitions[i]);
  }
  EXPECT_EQ(partitions[0].Count(), whole.Count());
  EXPECT_EQ(distinct_partitions[0].Count(), count);
}

TEST(HyperLogLogTest, ReadsTheOldestSupportedStorageFormat) {
  duckdb::MemoryStream stream;
  duckdb::SerializationOptions options;
  // SereneDB's oldest readable version is SDB_V1. DuckDB's V1_0_0 is outside
  // its storage format, so use the first SereneDB writer with today's reader.
  options.storage_compatibility =
    duckdb::StorageCompatibility::FromIndex(duckdb::StorageVersion::SDB_V1);

  HyperLogLog original;
  size_t inserted = 0;
  for (size_t limit = 1; limit <= 100'000'000; limit *= 10) {
    while (inserted < limit) {
      original.InsertElement(Hash(inserted++));
    }
    const auto count = original.Count();
    stream.Rewind();
    duckdb::BinarySerializer::Serialize(original, stream, options);
    stream.Rewind();
    const auto restored =
      duckdb::BinaryDeserializer::Deserialize<HyperLogLog>(stream);
    EXPECT_EQ(restored->Count(), count) << limit;
  }
}

}  // namespace
