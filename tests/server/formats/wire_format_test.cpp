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

#include <absl/strings/str_join.h>

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/io/files/zstd_file_system.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "server/formats/arena_span.hpp"
#include "server/formats/parquet/thrift/compact_reader.hpp"
#include "server/formats/parquet/thrift/compact_writer.hpp"
#include "server/formats/protobuf.hpp"
#include "server/remote/iceberg/expression/hash.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace std::literals;

TEST(WireFormatTest, ArenaSpanDefaultsAndStringPaths) {
  duckdb::ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  EXPECT_TRUE(duckdb::ArenaSpan<int64_t>::Allocate(arena, 0).empty());
  auto numbers = duckdb::ArenaSpan<int64_t>::Allocate(arena, 3);
  ASSERT_EQ(numbers.size(), 3);
  EXPECT_EQ(numbers[0], 0);
  numbers[2] = 7;
  EXPECT_EQ(numbers.back(), 7);
  int64_t sum = 0;
  for (const auto number : numbers) {
    sum += number;
  }
  EXPECT_EQ(sum, 7);

  // Parquet uses StrJoin in place of JoinArenaStrings for schema paths.
  auto parts = duckdb::ArenaSpan<std::string_view>::Allocate(arena, 3);
  parts[0] = "a";
  parts[1] = "bc";
  parts[2] = "d";
  EXPECT_EQ(absl::StrJoin(parts, "."), "a.bc.d");
  const duckdb::ArenaSpan<std::string_view> empty;
  EXPECT_TRUE(absl::StrJoin(empty, ".").empty());
}

TEST(WireFormatTest, ArenaSpanGrowthAndReservation) {
  duckdb::ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  duckdb::ArenaSpan<int64_t> list;
  EXPECT_TRUE(list.empty());
  for (int64_t i = 0; i < 100; ++i) {
    list.Append(arena) = i;
  }
  ASSERT_EQ(list.size(), 100);
  int64_t expected = 0;
  for (const auto value : list) {
    EXPECT_EQ(value, expected);
    ++expected;
  }

  duckdb::ArenaSpan<int64_t> reserved;
  reserved.Reserve(arena, 10);
  const auto* first = &reserved.Append(arena);
  for (int64_t i = 1; i < 10; ++i) {
    reserved.Append(arena) = i;
  }
  EXPECT_EQ(&reserved[0], first);
  EXPECT_EQ(reserved[9], 9);
  const auto& read_only = reserved;
  EXPECT_EQ(read_only[9], 9);
  EXPECT_EQ(read_only.end() - read_only.begin(), 10);
  reserved.Reserve(arena, 0);
  EXPECT_EQ(&reserved[0], first);

  auto fixed = duckdb::ArenaSpan<int64_t>::Allocate(arena, 2);
  fixed[0] = 7;
  fixed.push_back(arena, 8);
  ASSERT_EQ(fixed.size(), 3);
  EXPECT_EQ(fixed[0], 7);
  EXPECT_EQ(fixed[1], 0);
  EXPECT_EQ(fixed.back(), 8);
}

TEST(WireFormatTest, ArenaStringOwnsItsBytes) {
  duckdb::ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  std::string source = "pudge";
  const auto copy = duckdb::CopyToArena(arena, source);
  source[0] = 'x';
  EXPECT_EQ(copy, "pudge");
  EXPECT_TRUE(duckdb::CopyToArena(arena, {}).empty());
}

TEST(WireFormatTest, IcebergBucket) {
  alignas(4) constexpr uint8_t bytes[] = {0, 34, 0, 0, 0, 0, 0, 0, 0};
  EXPECT_EQ(duckdb::IcebergHash::HashInt64(34), 2017239379);
  EXPECT_EQ(duckdb::IcebergHash::Murmur3Hash32(bytes + 1, 8), 2017239379);
}

TEST(WireFormatTest, ProtobufFixedFields) {
  constexpr auto fields =
    "\x0d\x00\x00\x80\x3f\x11\x00\x00\x00\x00\x00\x00\x04\xc0"sv;
  std::string bytes;
  duckdb::ProtobufWriter writer{bytes};
  writer.AddFloat(1, 1.0f);
  writer.AddDouble(2, -2.5);
  EXPECT_EQ(bytes, fields);

  duckdb::ProtobufReader reader{fields};
  ASSERT_TRUE(reader.Next());
  EXPECT_EQ(reader.ReadFloat(), 1.0f);
  ASSERT_TRUE(reader.Next());
  EXPECT_EQ(reader.ReadDouble(), -2.5);
  EXPECT_FALSE(reader.Next());
}

TEST(WireFormatTest, ProtobufPackedFixedFields) {
  duckdb::ProtobufReader reader{"\x0a\x08\x01\x02\x03\x04\x05\x06\x07\x08"sv};
  ASSERT_TRUE(reader.Next());
  const auto values = reader.ReadPackedFixed64();
  ASSERT_EQ(values.size(), 1);
  EXPECT_EQ(*values.begin(), 0x0807060504030201ULL);
}

TEST(WireFormatTest, ThriftCompactDouble) {
  constexpr auto bytes = "\x00\x00\x00\x00\x00\x00\x04\xc0"sv;
  duckdb::ThriftCompactWriter writer;
  writer.Double(-2.5);
  EXPECT_EQ(writer.Release(), bytes);
  duckdb::ThriftCompactReader reader{duckdb::const_data_ptr_cast(bytes.data()),
                                     bytes.size()};
  EXPECT_EQ(reader.ReadDouble(), -2.5);
}

TEST(WireFormatTest, ZstdSkippableFrame) {
  constexpr uint8_t bytes[] = {0x50, 0x2a, 0x4d, 0x18, 1, 0, 0, 0, 42};
  duckdb::ZStdFileSystem fs;
  irs::TrackedVector<duckdb::PieceSpan> pieces;
  EXPECT_TRUE(fs.FindPieces(bytes, sizeof(bytes), pieces));
  EXPECT_TRUE(pieces.empty());
  EXPECT_FALSE(fs.FindPieces(bytes, sizeof(bytes) - 1, pieces));
}

}  // namespace
