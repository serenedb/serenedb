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
#include <cstdint>
#include <cstring>
#include <limits>
#include <utility>

#include "iresearch/io/cache/memory_reader.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

TEST(memory_stream_test, reads_and_writes_share_position) {
  duckdb::MemoryStream stream{8};
  for (uint32_t i = 0; i < 1000; ++i) {
    stream.Write(i);
    stream.Write(static_cast<uint8_t>(i));
  }
  ASSERT_EQ(stream.GetPosition(), 5000);
  ASSERT_EQ(stream.Position(), 5000);
  ASSERT_GE(stream.GetCapacity(), 5000);

  stream.Rewind();
  ASSERT_EQ(stream.GetPosition(), 0);
  for (uint32_t i = 0; i < 1000; ++i) {
    ASSERT_EQ(stream.Read<uint32_t>(), i);
    ASSERT_EQ(stream.Read<uint8_t>(), static_cast<uint8_t>(i));
  }
  ASSERT_EQ(stream.GetPosition(), 5000);

  stream.SetPosition(4);
  ASSERT_EQ(stream.Read<uint8_t>(), 0);
  stream.Write<uint32_t>(0xDEADBEEF);
  ASSERT_EQ(stream.GetPosition(), 9);
  ASSERT_EQ(stream.Read<uint8_t>(), 1);
  stream.SetPosition(5);
  ASSERT_EQ(stream.Read<uint32_t>(), 0xDEADBEEF);

  stream.Rewind();
  stream.Write<uint64_t>(42);
  ASSERT_EQ(stream.GetPosition(), 8);
  stream.Rewind();
  ASSERT_EQ(stream.Read<uint64_t>(), 42);

  const auto beyond = stream.GetCapacity() + 100;
  stream.SetPosition(beyond);
  ASSERT_GE(stream.GetCapacity(), beyond);
  stream.Write<uint32_t>(7);
  stream.SetPosition(beyond);
  ASSERT_EQ(stream.Read<uint32_t>(), 7);
}

TEST(memory_stream_test, zero_length_reads_need_no_buffer) {
  std::array<uint8_t, 1> bytes{42};
  duckdb::MemoryStream stream{bytes.data(), bytes.size()};
  duckdb::MemoryReader reader{bytes};
  const auto check = [](auto& input) {
    input.ReadData(nullptr, 0);
    uint8_t value;
    input.ReadData(&value, 1);
    ASSERT_EQ(value, 42);
    input.ReadData(nullptr, 0);
  };
  check(stream);
  check(reader);
  ASSERT_EQ(stream.GetPosition(), bytes.size());
  ASSERT_EQ(reader.Position(), bytes.size());
}

TEST(memory_stream_test, borrowed_buffer_has_fixed_capacity) {
  std::array<uint8_t, 16> buffer;
  duckdb::MemoryStream stream{buffer.data(), buffer.size()};
  stream.Write<uint64_t>(1);
  stream.Write<uint64_t>(2);
  ASSERT_THROW(stream.Write<uint8_t>(3), irs::InternalError);
  ASSERT_EQ(stream.GetPosition(), buffer.size());
  ASSERT_EQ(stream.GetData(), buffer.data());
  stream.Rewind();
  ASSERT_EQ(stream.Read<uint64_t>(), 1);
  ASSERT_EQ(stream.Read<uint64_t>(), 2);
  ASSERT_THROW(stream.Read<uint8_t>(), irs::DataCorrupted);

  duckdb::MemoryStream moved{std::move(stream)};
  ASSERT_EQ(moved.GetPosition(), buffer.size());
  ASSERT_EQ(stream.GetCapacity(), 0);
  moved.SetPosition(8);
  ASSERT_EQ(moved.Read<uint64_t>(), 2);
}

TEST(memory_stream_test, varints_at_buffer_end) {
  constexpr uint64_t kValues[] = {
    0,
    1,
    127,
    128,
    16383,
    16384,
    0xFFFFFFFF,
    0x100000000,
    1ULL << 56,
    1ULL << 63,
    std::numeric_limits<uint64_t>::max(),
  };
  duckdb::MemoryStream stream{8};
  for (const auto value : kValues) {
    stream.WriteVarint(value);
    stream.WriteVarint(static_cast<uint32_t>(value));
    stream.WriteVarint(static_cast<int64_t>(value));
  }

  const auto written = stream.GetPosition();
  duckdb::MemoryStream exact{stream.GetData(), written};
  for (const auto value : kValues) {
    ASSERT_EQ(exact.ReadVarint<uint64_t>(), value);
    ASSERT_EQ(exact.ReadVarint<uint32_t>(), static_cast<uint32_t>(value));
    ASSERT_EQ(exact.ReadVarint<int64_t>(), static_cast<int64_t>(value));
  }
  ASSERT_EQ(exact.GetPosition(), written);
  ASSERT_THROW(exact.ReadVarint<uint64_t>(), irs::DataCorrupted);

  std::array<uint8_t, 32> endless;
  endless.fill(0xFF);
  duckdb::MemoryStream corrupt{endless.data(), endless.size()};
  ASSERT_THROW(corrupt.ReadVarint<uint64_t>(), irs::DataCorrupted);
  // A truncated varint runs out of input before it can exceed the length limit.
  duckdb::MemoryStream truncated{endless.data(), 5};
  ASSERT_THROW(truncated.ReadVarint<uint64_t>(), irs::DataCorrupted);
}

TEST(memory_stream_test, memory_reader_positions_and_bounds) {
  std::array<uint8_t, 64> buffer;
  for (size_t i = 0; i < buffer.size(); ++i) {
    buffer[i] = static_cast<uint8_t>(i * 7 + 1);
  }
  const duckdb::MemoryReader empty;
  ASSERT_FALSE(empty);
  ASSERT_FALSE(empty.File());
  ASSERT_EQ(empty.Position(), 0);

  duckdb::MemoryReader in{buffer};
  ASSERT_TRUE(in);
  ASSERT_FALSE(in.File());
  ASSERT_EQ(in.Data(), buffer.data());
  ASSERT_EQ(in.Current(), buffer.data());
  ASSERT_EQ(in.Read<uint8_t>(), buffer[0]);
  ASSERT_EQ(in.Read<uint32_t>(), duckdb::Load<uint32_t>(buffer.data() + 1));
  ASSERT_EQ(in.Position(), 5);
  in.Skip(3);
  in.Consume(2);
  in.ReadAheadUntil(buffer.size());
  ASSERT_EQ(in.Position(), 10);
  ASSERT_EQ(in.Current(), buffer.data() + 10);

  auto copy = in;
  ASSERT_EQ(copy.Read<uint16_t>(), duckdb::Load<uint16_t>(buffer.data() + 10));
  ASSERT_EQ(in.Position(), 10);
  in = copy;
  ASSERT_EQ(in.Position(), 12);

  in.Seek(60);
  std::array<uint8_t, 8> tail;
  in.ReadData(tail.data(), 4);
  ASSERT_EQ(std::memcmp(tail.data(), buffer.data() + 60, 4), 0);
  ASSERT_EQ(in.Position(), buffer.size());
  in.Seek(60);
  ASSERT_THROW(in.ReadData(tail.data(), tail.size()), irs::DataCorrupted);
  ASSERT_EQ(in.Position(), 60);
}

}  // namespace
