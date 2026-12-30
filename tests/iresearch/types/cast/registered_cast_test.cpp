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

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/logical_type.hpp"

namespace duckdb {
namespace {

template<int Tag>
bool Marker(Vector&, Vector&, idx_t, CastParameters&) {
  ADD_FAILURE() << Tag;
  return false;
}

TEST(RegisteredCastTest, ExactNamesTakePriorityOverFamilyCasts) {
  CastFunctionSet casts;
  GetCastFunctionInput input;
  const auto lookup = [&](const LogicalType& source,
                          const LogicalType& target) {
    return casts.GetCastFunction(source, target, input);
  };
  const auto structure = LogicalType::STRUCT({{"a", LogicalType::INTEGER}});
  const auto pair = structure.WithOid(1, "pair");
  const auto other = structure.WithOid(2, "other_pair");
  const auto any_structure = LogicalType::STRUCT({{"any", LogicalType::ANY}});
  const auto text = LogicalType::VARCHAR;

  casts.RegisterCastFunction(pair, any_structure, Marker<1>);
  EXPECT_TRUE(lookup(pair, pair).IsNopCast());
  EXPECT_TRUE(lookup(pair, LogicalType::STRUCT({{"b", LogicalType::INTEGER}}))
                .UsesFunction(Marker<1>));

  casts.RegisterCastFunction(pair, text, Marker<2>);
  casts.RegisterCastFunction(other, text, Marker<3>);
  casts.RegisterCastFunction(text, pair, Marker<4>);
  EXPECT_TRUE(lookup(pair, text).UsesFunction(Marker<2>));
  EXPECT_TRUE(lookup(other, text).UsesFunction(Marker<3>));
  EXPECT_TRUE(lookup(text, pair).UsesFunction(Marker<4>));
  EXPECT_FALSE(lookup(text, other).UsesFunction(Marker<4>));
  casts.RegisterCastFunction(text, any_structure, Marker<5>);
  EXPECT_TRUE(lookup(text, pair).UsesFunction(Marker<4>));
  EXPECT_TRUE(lookup(text, other).UsesFunction(Marker<5>));
  casts.RegisterCastFunction(text, other, Marker<6>);
  EXPECT_TRUE(lookup(text, pair).UsesFunction(Marker<4>));
  EXPECT_TRUE(lookup(text, other).UsesFunction(Marker<6>));

  casts.RegisterCastFunction(any_structure, LogicalType::UUID, Marker<7>);
  EXPECT_TRUE(lookup(pair, LogicalType::UUID).UsesFunction(Marker<7>));
  EXPECT_TRUE(lookup(structure, LogicalType::UUID).UsesFunction(Marker<7>));
}

TEST(RegisteredCastTest, ListsOfNamedTypesRemainDistinct) {
  CastFunctionSet casts;
  GetCastFunctionInput input;
  const auto type = LogicalType::STRUCT({{"a", LogicalType::INTEGER}});
  const auto pairs = LogicalType::LIST(type.WithOid(1, "pair"));
  const auto others = LogicalType::LIST(type.WithOid(2, "other_pair"));
  const auto text = LogicalType::VARCHAR;
  const LogicalType literal{LogicalTypeId::STRING_LITERAL};
  casts.RegisterCastFunction(text, pairs, Marker<1>);
  casts.RegisterCastFunction(literal, pairs, Marker<2>);
  EXPECT_TRUE(
    casts.GetCastFunction(text, pairs, input).UsesFunction(Marker<1>));
  EXPECT_TRUE(
    casts.GetCastFunction(literal, pairs, input).UsesFunction(Marker<2>));
  EXPECT_FALSE(
    casts.GetCastFunction(text, others, input).UsesFunction(Marker<1>));
  casts.RegisterCastFunction(text, LogicalType::LIST(LogicalType::ANY),
                             Marker<3>);
  EXPECT_TRUE(
    casts.GetCastFunction(text, pairs, input).UsesFunction(Marker<1>));
  EXPECT_TRUE(
    casts.GetCastFunction(text, others, input).UsesFunction(Marker<3>));
  EXPECT_TRUE(
    casts.GetCastFunction(text, LogicalType::LIST(LogicalType::INTEGER), input)
      .UsesFunction(Marker<3>));
}

}  // namespace
}  // namespace duckdb
