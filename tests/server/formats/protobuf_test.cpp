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

#include <absl/strings/str_cat.h>

#include <array>
#include <cstdint>
#include <initializer_list>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"
#include "server/formats/protobuf.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::ProtobufReader;
using duckdb::ProtobufWireType;
using duckdb::ProtobufWriter;
using std::literals::operator""sv;

template<typename Buffer>
Buffer WriteMessage() {
  Buffer buffer;
  ProtobufWriter writer{buffer};
  writer.AddUint64(1, 300);
  writer.AddUint32(2, 7);
  writer.AddInt64(3, -5);
  writer.AddInt32(4, -6);
  writer.AddBool(5, true);
  writer.AddSint64(6, -1234567);
  writer.AddFloat(7, 1.5f);
  writer.AddDouble(8, -2.25);
  writer.AddString(9, "hello");
  {
    ProtobufWriter nested{writer, 10};
    nested.AddString(1, "inner");
  }
  {
    ProtobufWriter nested{writer, 11};
    nested.AddString(1, std::string(300, 'x'));
  }
  constexpr std::array<uint32_t, 3> kValues{1, 200, 70000};
  writer.AddPackedUint32(12, kValues.begin(), kValues.end());
  writer.AddPackedUint32(13, kValues.end(), kValues.end());
  {
    ProtobufWriter packed{writer, 14};
    packed.AddElement(duckdb::EncodingUtil::ZigZagEncode(int64_t{-3}));
    packed.AddElement(duckdb::EncodingUtil::ZigZagEncode(int64_t{4}));
  }
  {
    ProtobufWriter empty{writer, 15};
  }
  return buffer;
}

template<typename T>
void CheckPacked(const auto& packed, std::initializer_list<T> expected) {
  ASSERT_EQ(packed.size(), expected.size());
  auto next = expected.begin();
  for (const auto value : packed) {
    ASSERT_NE(next, expected.end());
    EXPECT_EQ(value, *next);
    ++next;
  }
  EXPECT_EQ(next, expected.end());
}

void CheckMessage(const auto& bytes) {
  ProtobufReader reader{bytes.data(), bytes.size()};
  ASSERT_TRUE(reader.Next());
  EXPECT_EQ(reader.Tag(), 1);
  EXPECT_EQ(reader.WireType(), ProtobufWireType::VARINT);
  EXPECT_EQ(reader.ReadUint64(), 300);
  ASSERT_TRUE(reader.Next());
  EXPECT_EQ(reader.ReadUint32(), 7);
  ASSERT_TRUE(reader.Next());
  EXPECT_EQ(reader.ReadInt64(), -5);
  ASSERT_TRUE(reader.Next());
  EXPECT_EQ(reader.ReadInt32(), -6);
  ASSERT_TRUE(reader.Next());
  EXPECT_TRUE(reader.ReadBool());
  ASSERT_TRUE(reader.Next());
  EXPECT_EQ(reader.ReadSint64(), -1234567);
  ASSERT_TRUE(reader.Next());
  EXPECT_EQ(reader.WireType(), ProtobufWireType::FIXED32);
  EXPECT_EQ(reader.ReadFloat(), 1.5f);
  ASSERT_TRUE(reader.Next());
  EXPECT_EQ(reader.WireType(), ProtobufWireType::FIXED64);
  EXPECT_EQ(reader.ReadDouble(), -2.25);
  ASSERT_TRUE(reader.Next());
  EXPECT_EQ(reader.ReadView(), "hello");
  ASSERT_TRUE(reader.Next());
  auto inner = reader.ReadMessage();
  ASSERT_TRUE(inner.Next());
  EXPECT_EQ(inner.ReadView(), "inner");
  EXPECT_FALSE(inner.Next());
  ASSERT_TRUE(reader.Next());
  auto longer = reader.ReadMessage();
  ASSERT_TRUE(longer.Next());
  EXPECT_EQ(longer.ReadView(), std::string(300, 'x'));
  EXPECT_FALSE(longer.Next());
  ASSERT_TRUE(reader.Next());
  EXPECT_EQ(reader.Tag(), 12);
  CheckPacked<uint32_t>(reader.ReadPackedUint32(), {1, 200, 70000});
  ASSERT_TRUE(reader.Next());
  EXPECT_EQ(reader.Tag(), 14);
  CheckPacked<int64_t>(reader.ReadPackedSint64(), {-3, 4});
  EXPECT_FALSE(reader.Next());
}

TEST(ProtobufTest, StringAndVectorRoundTripsOmitEmptyFields) {
  CheckMessage(WriteMessage<std::string>());
  CheckMessage(WriteMessage<std::vector<char>>());
}

TEST(ProtobufTest, SkipsEveryWireType) {
  const auto buffer = WriteMessage<std::string>();
  ProtobufReader reader{buffer};
  size_t fields = 0;
  while (reader.Next()) {
    reader.Skip();
    ++fields;
  }
  EXPECT_EQ(fields, 13);
}

TEST(ProtobufTest, FixedAndPackedFieldsOfEveryWidth) {
  // Literal wire bytes keep the reference independent of host byte order.
  constexpr auto kFields =
    "\x0d\xfe\xff\xff\xff"
    "\x11\xfd\xff\xff\xff\xff\xff\xff\xff"
    "\x1d\xfe\xff\xff\xff"
    "\x21\xfd\xff\xff\xff\xff\xff\xff\xff"
    "\x28\x03\x30\x02"
    "\x3a\x10\x00\x00\x00\x00\x00\x00\xe0\x3f\x00\x00\x00\x00\x00\x00\xf0\xbf"
    "\x42\x10\x01\x00\x00\x00\x00\x00\x00\x00\x02\x00\x00\x00\x00\x00\x00\x00"
    "\x4a\x02\x01\x7f\x52\x03\x05\x80\x01"sv;
  ProtobufReader reader{kFields};
  ASSERT_TRUE(reader.Next());
  EXPECT_EQ(reader.ReadFixed32(), 0xfffffffeU);
  ASSERT_TRUE(reader.Next());
  EXPECT_EQ(reader.ReadFixed64(), 0xfffffffffffffffdULL);
  ASSERT_TRUE(reader.Next());
  EXPECT_EQ(reader.ReadSfixed32(), -2);
  ASSERT_TRUE(reader.Next());
  EXPECT_EQ(reader.ReadSfixed64(), -3);
  ASSERT_TRUE(reader.Next());
  EXPECT_EQ(reader.ReadSint32(), -2);
  ASSERT_TRUE(reader.Next());
  EXPECT_EQ(reader.ReadEnum(), 2);
  ASSERT_TRUE(reader.Next());
  CheckPacked<double>(reader.ReadPackedDouble(), {0.5, -1.0});
  ASSERT_TRUE(reader.Next());
  CheckPacked<uint64_t>(reader.ReadPackedFixed64(), {1, 2});
  ASSERT_TRUE(reader.Next());
  CheckPacked<int32_t>(reader.ReadPackedInt32(), {1, 127});
  ASSERT_TRUE(reader.Next());
  CheckPacked<uint64_t>(reader.ReadPackedUint64(), {5, 128});
  EXPECT_FALSE(reader.Next());
}

void ExpectInvalid(std::string_view bytes, std::string_view reason,
                   void (*read)(ProtobufReader&)) {
  ProtobufReader reader{bytes};
  try {
    read(reader);
    FAIL() << "Accepted invalid Protobuf " << testing::PrintToString(bytes);
  } catch (const duckdb::InvalidInputException& error) {
    EXPECT_EQ(duckdb::ErrorData{error}.RawMessage(),
              absl::StrCat("Invalid Protobuf: ", reason));
  }
}

TEST(ProtobufTest, RejectsMalformedFieldsWithinMessageBounds) {
  const auto skip = [](ProtobufReader& reader) {
    while (reader.Next()) {
      reader.Skip();
    }
  };
  constexpr auto kTruncated = "a value runs past the end of its bytes";
  constexpr auto kOutOfRange = "a field number is out of range";
  constexpr auto kPartial = "a packed field ends inside a value";
  ExpectInvalid("\x08\xff\xff"sv, kTruncated, skip);
  ExpectInvalid("\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff"sv,
                "a varint is longer than ten bytes", skip);
  ExpectInvalid("\x0b"sv, "a field has an unknown wire type", skip);
  ExpectInvalid("\x00"sv, kOutOfRange, skip);
  ExpectInvalid("\x80\x80\x80\x80\x80\x01"sv, kOutOfRange, skip);
  ExpectInvalid("\x0a\x05xy"sv, "a value is longer than the bytes left", skip);
  ExpectInvalid("\x09\x01\x02"sv, kTruncated, skip);
  ExpectInvalid("\x0d\x01"sv, kTruncated, skip);
  ExpectInvalid("\x08\x01"sv, "a field has another wire type than its value",
                [](ProtobufReader& reader) {
                  ASSERT_TRUE(reader.Next());
                  reader.ReadView();
                });
  ExpectInvalid("\x0a\x05\x00\x00\x00\x00\x00"sv, kPartial,
                [](ProtobufReader& reader) {
                  ASSERT_TRUE(reader.Next());
                  reader.ReadPackedDouble();
                });
  ExpectInvalid("\x0a\x01\x80"sv, kTruncated, [](ProtobufReader& reader) {
    ASSERT_TRUE(reader.Next());
    for ([[maybe_unused]] const auto value : reader.ReadPackedUint64()) {
    }
  });
  ExpectInvalid("\x0a\x03\x00\x00\x00"sv, kPartial, [](ProtobufReader& reader) {
    ASSERT_TRUE(reader.Next());
    const auto bytes = reader.ReadView();
    const auto* pos = bytes.data();
    ProtobufReader::DecodeFixed<uint64_t>(pos, pos + bytes.size());
  });
}

}  // namespace
