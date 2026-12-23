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

#include <cstddef>
#include <cstdint>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/enums/constraint_check_mode.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/identifier.hpp>
#include <iresearch/common/serializer/binary_deserializer.hpp>
#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/common/storage_compatibility.hpp>
#include <iresearch/parser/constraint.hpp>
#include <iresearch/parser/constraints/unique_constraint.hpp>
#include <memory>
#include <string>
#include <vector>

#include "tests_shared.hpp"

namespace {

using duckdb::BinaryDeserializer;
using duckdb::BinarySerializer;
using duckdb::ConstraintCheckMode;
using duckdb::Deserializer;
using duckdb::MemoryStream;
using duckdb::Serializer;
using duckdb::UniqueConstraint;

struct Bar {
  uint32_t b = 0;

  void Serialize(Serializer& out) const { out.WriteProperty(1, "b", b); }

  static std::unique_ptr<Bar> Deserialize(Deserializer& in) {
    auto result = std::make_unique<Bar>();
    in.ReadProperty(1, "b", result->b);
    return result;
  }
};

struct Foo {
  int32_t a = 0;
  int32_t c = 0;
  std::unique_ptr<Bar> bar;

  void Serialize(Serializer& out) const {
    out.WriteProperty(1, "a", a);
    out.WritePropertyWithDefault<std::unique_ptr<Bar>>(2, "bar", bar, nullptr);
    out.WriteProperty(3, "c", c);
  }

  static std::unique_ptr<Foo> Deserialize(Deserializer& in) {
    auto result = std::make_unique<Foo>();
    in.ReadProperty(1, "a", result->a);
    in.ReadPropertyWithExplicitDefault<std::unique_ptr<Bar>>(
      2, "bar", result->bar, nullptr);
    in.ReadProperty(3, "c", result->c);
    return result;
  }
};

duckdb::idx_t WriteWithoutDefaults(MemoryStream& stream, const auto& input) {
  stream.Rewind();
  duckdb::SerializationOptions options;
  options.serialize_default_values = false;
  BinarySerializer::Serialize(input, stream, options);
  const auto size = stream.GetPosition();
  stream.Rewind();
  return size;
}

TEST(BinarySerializationTest, ExplicitDefaultIsOmitted) {
  duckdb::Allocator allocator;
  MemoryStream stream{allocator};
  Foo input{.a = 42, .c = 44, .bar = std::make_unique<Bar>(43u)};
  const auto with_bar = WriteWithoutDefaults(stream, input);
  auto output = BinaryDeserializer::Deserialize<Foo>(stream);
  ASSERT_TRUE(output);
  EXPECT_EQ(output->a, input.a);
  ASSERT_TRUE(output->bar);
  EXPECT_EQ(output->bar->b, input.bar->b);
  EXPECT_EQ(output->c, input.c);

  input.bar.reset();
  const auto without_bar = WriteWithoutDefaults(stream, input);
  output = BinaryDeserializer::Deserialize<Foo>(stream);
  ASSERT_TRUE(output);
  EXPECT_EQ(output->a, input.a);
  EXPECT_FALSE(output->bar);
  EXPECT_EQ(output->c, input.c);
  EXPECT_GT(with_bar, without_bar);
}

struct Complex {
  int32_t c1 = 0;
  std::string c2;

  void Serialize(Serializer& out) const {
    out.WriteProperty(1, "c1", c1);
    out.WriteProperty(2, "c2", c2);
  }

  static std::unique_ptr<Complex> Deserialize(Deserializer& in) {
    auto result = std::make_unique<Complex>();
    in.ReadProperty(1, "c1", result->c1);
    in.ReadProperty(2, "c2", result->c2);
    return result;
  }
};

struct FooV1 {
  int32_t p1 = 0;
  int32_t p3 = 0;
  std::vector<std::unique_ptr<Complex>> p2;
  std::unique_ptr<Complex> p4;

  void Serialize(Serializer& out) const {
    out.WriteProperty(1, "p1", p1);
    out.WritePropertyWithDefault(2, "p2", p2);
    out.WriteProperty(3, "p3", p3);
    out.WriteProperty(4, "p4", p4);
  }

  static std::unique_ptr<FooV1> Deserialize(Deserializer& in) {
    auto result = std::make_unique<FooV1>();
    in.ReadProperty(1, "p1", result->p1);
    in.ReadPropertyWithDefault(2, "p2", result->p2);
    in.ReadProperty(3, "p3", result->p3);
    in.ReadProperty(4, "p4", result->p4);
    return result;
  }
};

struct FooV2 {
  int32_t p1 = 0;
  int32_t p3 = 0;
  std::unique_ptr<Complex> p4;
  std::unique_ptr<Complex> p5;

  void Serialize(Serializer& out) const {
    out.WriteProperty(1, "p1", p1);
    out.WriteProperty(3, "p3", p3);
    out.WriteProperty(4, "p4", p4);
    out.WritePropertyWithDefault(5, "p5", p5);
  }

  static std::unique_ptr<FooV2> Deserialize(Deserializer& in) {
    auto result = std::make_unique<FooV2>();
    in.ReadProperty(1, "p1", result->p1);
    in.ReadDeletedProperty<decltype(FooV1::p2)>(2, "p2");
    in.ReadProperty(3, "p3", result->p3);
    in.ReadProperty(4, "p4", result->p4);
    in.ReadPropertyWithDefault(5, "p5", result->p5);
    return result;
  }
};

void CheckCommonProperties(const auto& input, const auto& output) {
  EXPECT_EQ(output.p1, input.p1);
  EXPECT_EQ(output.p3, input.p3);
  ASSERT_TRUE(output.p4);
  EXPECT_EQ(output.p4->c1, input.p4->c1);
  EXPECT_EQ(output.p4->c2, input.p4->c2);
}

TEST(BinarySerializationTest, DeletedAndAddedProperties) {
  FooV1 v1{
    .p1 = 1,
    .p3 = 6,
    .p2 = {},
    .p4 = std::make_unique<Complex>(1, "foo"),
  };
  v1.p2.reserve(2);
  v1.p2.push_back(std::make_unique<Complex>(2, "3"));
  v1.p2.push_back(std::make_unique<Complex>(4, "5"));
  FooV2 v2{
    .p1 = 1,
    .p3 = 3,
    .p4 = std::make_unique<Complex>(1, "foo"),
    .p5 = nullptr,
  };

  duckdb::Allocator allocator;
  MemoryStream stream{allocator};
  WriteWithoutDefaults(stream, v1);
  auto old_reader = BinaryDeserializer::Deserialize<FooV1>(stream);
  ASSERT_TRUE(old_reader);
  CheckCommonProperties(v1, *old_reader);
  ASSERT_EQ(old_reader->p2.size(), v1.p2.size());
  for (size_t i = 0; i < v1.p2.size(); ++i) {
    SCOPED_TRACE(i);
    ASSERT_TRUE(old_reader->p2[i]);
    EXPECT_EQ(old_reader->p2[i]->c1, v1.p2[i]->c1);
    EXPECT_EQ(old_reader->p2[i]->c2, v1.p2[i]->c2);
  }

  WriteWithoutDefaults(stream, v2);
  auto new_reader = BinaryDeserializer::Deserialize<FooV2>(stream);
  ASSERT_TRUE(new_reader);
  CheckCommonProperties(v2, *new_reader);
  EXPECT_EQ(new_reader->p5, v2.p5);

  WriteWithoutDefaults(stream, v1);
  new_reader = BinaryDeserializer::Deserialize<FooV2>(stream);
  ASSERT_TRUE(new_reader);
  CheckCommonProperties(v1, *new_reader);
  EXPECT_FALSE(new_reader->p5);

  WriteWithoutDefaults(stream, v2);
  old_reader = BinaryDeserializer::Deserialize<FooV1>(stream);
  ASSERT_TRUE(old_reader);
  CheckCommonProperties(v2, *old_reader);
  EXPECT_TRUE(old_reader->p2.empty());

  v2.p5 = std::make_unique<Complex>(2, "foo");
  WriteWithoutDefaults(stream, v2);
  EXPECT_THROW(BinaryDeserializer::Deserialize<FooV1>(stream),
               duckdb::SerializationException);

  WriteWithoutDefaults(stream, v2);
  new_reader = BinaryDeserializer::Deserialize<FooV2>(stream);
  ASSERT_TRUE(new_reader);
  CheckCommonProperties(v2, *new_reader);
  ASSERT_TRUE(new_reader->p5);
  EXPECT_EQ(new_reader->p5->c1, 2);
  EXPECT_EQ(new_reader->p5->c2, "foo");
}

TEST(BinarySerializationTest, ConstraintCheckModeRoundTrip) {
  for (const auto mode :
       {ConstraintCheckMode::DEFAULT, ConstraintCheckMode::IMMEDIATE,
        ConstraintCheckMode::DEFERRED}) {
    for (const bool primary : {false, true}) {
      const UniqueConstraint constraint{std::vector<duckdb::Identifier>{"i"},
                                        primary, mode};
      const auto expected = constraint.ToString();
      SCOPED_TRACE(expected);
      duckdb::Allocator allocator;
      MemoryStream stream{allocator};
      duckdb::SerializationOptions options;
      options.storage_compatibility =
        duckdb::StorageCompatibility::SereneDBLatest();
      BinarySerializer::Serialize(constraint, stream, options);
      stream.Rewind();
      const auto restored =
        BinaryDeserializer::Deserialize<duckdb::Constraint>(stream);
      ASSERT_TRUE(restored);
      EXPECT_EQ(restored->Cast<UniqueConstraint>().check_mode, mode);
      EXPECT_EQ(restored->ToString(), expected);
    }
  }
}

}  // namespace
