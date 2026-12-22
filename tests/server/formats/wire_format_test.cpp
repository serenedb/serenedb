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

#include <cstdint>
#include "server/formats/protobuf.hpp"
#include "server/remote/iceberg/expression/hash.hpp"
#include "server/formats/parquet/thrift/compact_reader.hpp"
#include "server/formats/parquet/thrift/compact_writer.hpp"
#include "server/formats/parquet/zstd_file_system.hpp"
#include <string>
#include <string_view>
#include <vector>

#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace std::literals;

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
  std::vector<duckdb::PieceSpan> pieces;
  EXPECT_TRUE(fs.FindPieces(bytes, sizeof(bytes), pieces));
  EXPECT_TRUE(pieces.empty());
  EXPECT_FALSE(fs.FindPieces(bytes, sizeof(bytes) - 1, pieces));
}

}  // namespace
