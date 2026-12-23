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

#include <iresearch/common/allocator.hpp>
#include <iresearch/common/enums/constraint_check_mode.hpp>
#include <iresearch/common/identifier.hpp>
#include <iresearch/common/serializer/binary_deserializer.hpp>
#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/common/storage_compatibility.hpp>
#include <iresearch/parser/constraint.hpp>
#include <iresearch/parser/constraints/unique_constraint.hpp>
#include <vector>

namespace {

using duckdb::BinaryDeserializer;
using duckdb::BinarySerializer;
using duckdb::ConstraintCheckMode;
using duckdb::MemoryStream;
using duckdb::UniqueConstraint;

TEST(UniqueConstraintTest, ConstraintCheckModeRoundTrip) {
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
