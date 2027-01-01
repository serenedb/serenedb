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

#include <absl/algorithm/container.h>
#include <gtest/gtest.h>

#include <set>
#include <string>

#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/log/definition_io.hpp"
#include "tests/server/catalog/every_kind.hpp"
#include "tests/server/catalog/objects.hpp"

namespace sdb::catalog {
namespace {

std::string BytesOf(const Object& object) {
  duckdb::MemoryStream stream;
  duckdb::BinarySerializer sink{stream};
  WriteObject(sink, object);
  return {reinterpret_cast<const char*>(stream.GetData()),
          stream.GetPosition()};
}

std::shared_ptr<Object> ObjectOf(std::string bytes) {
  duckdb::MemoryStream stream{
    reinterpret_cast<duckdb::data_ptr_t>(bytes.data()), bytes.size()};
  duckdb::BinaryDeserializer source{stream};
  return ReadObject(source);
}

std::string Varint(Oid oid) {
  std::string bytes;
  while (oid >= 0x80) {
    bytes.push_back(static_cast<char>(oid | 0x80));
    oid >>= 7;
  }
  bytes.push_back(static_cast<char>(oid));
  return bytes;
}

TEST(DefinitionIoTest, EveryKindIsReadAsItWasWritten) {
  std::set<Kind> kinds;
  for (const auto& object : test::EveryKind()) {
    kinds.insert(object->header.kind);
    const auto bytes = BytesOf(*object);
    const auto read = ObjectOf(bytes);
    EXPECT_EQ(read->header, object->header);
    EXPECT_EQ(BytesOf(*read), bytes) << object->header.name;
    EXPECT_EQ(UsesOf(*read), UsesOf(*object)) << object->header.name;
    EXPECT_EQ(PartsOf(*read), PartsOf(*object)) << object->header.name;
  }
  EXPECT_EQ(kinds.size(), 21);
}

TEST(DefinitionIoTest, NewNumbersReachEveryPlaceOfADefinition) {
  constexpr Oid kShift = 1'000'000;
  for (const auto& object : test::EveryKind()) {
    const auto shifted = Renumbered(*object, [](Oid oid) {
      return oid < kFirstStoredOid ? oid : oid + kShift;
    });
    const auto bytes = BytesOf(*shifted);
    for (Oid number = 1; number != 140; ++number) {
      EXPECT_FALSE(bytes.contains(Varint(test::Stored(number))))
        << object->header.name << " " << number;
    }
    if (const auto* table = object->If<TableDefinition>()) {
      EXPECT_TRUE(absl::c_equal(
        shifted->As<TableDefinition>().columns, table->columns,
        [](const Column& a, const Column& b) {
          return a.storage == b.storage && a.oid == b.oid + kShift;
        }));
    }
    const auto back = Renumbered(*shifted, [](Oid oid) {
      return oid < kFirstStoredOid ? oid : oid - kShift;
    });
    EXPECT_EQ(BytesOf(*back), BytesOf(*object)) << object->header.name;
  }
}

}  // namespace
}  // namespace sdb::catalog
