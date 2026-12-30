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

#include <map>
#include <set>
#include <string>
#include <vector>

#include "server/catalog/definition/references.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/subquery.hpp"
#include "server/parser/expression/type.hpp"
#include "server/parser/statement/select.hpp"
#include "tests/server/catalog/every_kind.hpp"
#include "tests/server/catalog/objects.hpp"

namespace sdb::catalog {
namespace {

using duckdb::LogicalType;
using test::Make;
using test::MakeColumn;
using test::Stored;

using Oids = std::vector<Oid>;

Oids Numbers(std::initializer_list<uint32_t> numbers) {
  Oids oids;
  for (const auto number : numbers) {
    oids.push_back(Stored(number));
  }
  return oids;
}

TEST(ReferencesTest, WhatEveryKindRefersTo) {
  const std::map<std::string, std::vector<Use>> expected{
    {"alice", {}},
    {"fast", {{Stored(2)}}},
    {"bucket", {{Stored(2)}}},
    {"shop", {{Stored(2)}, {Stored(3)}}},
    {"lake", {{Stored(2)}, {Stored(4)}, {Stored(14)}}},
    {"origin", {}},
    {"public", {{Stored(2)}, {Stored(5)}}},
    {"feed", {{Stored(2)}, {Stored(5)}}},
    {"orders",
     {
       {Stored(1)},
       {Stored(1), Stored(101)},
       {Stored(2)},
       {Stored(2), Stored(101)},
       {Stored(3)},
       {Stored(6)},
       {Stored(8), Stored(101)},
       {Stored(9), Stored(103)},
       {Stored(9), Stored(106)},
       {Stored(10), Stored(100)},
     }},
    {"ids",
     {
       {Stored(2)},
       {Stored(6)},
       {Stored(7)},
       {Stored(8), Stored(111)},
       {Stored(9)},
       {Stored(100)},
     }},
    {"numbers", {{Stored(2)}, {Stored(6)}, {Stored(7)}, {Stored(100)}}},
    {"mood", {{Stored(2)}, {Stored(6)}, {Stored(9), Stored(120)}}},
    {"double", {{Stored(2)}, {Stored(6)}, {Stored(8)}}},
    {"words", {{Stored(2)}, {Stored(6)}}},
    {"nightly", {{Stored(2)}, {Stored(5)}, {Stored(6)}, {Stored(12)}}},
    {"orders_body",
     {
       {Stored(3)},
       {Stored(7)},
       {Stored(8)},
       {Stored(8), 1},
       {Stored(9)},
       {Stored(11)},
       {Stored(100)},
       {Stored(101)},
     }},
    {"audit", {{Stored(7)}, {Stored(100)}, {Stored(101)}}},
  };
  for (const auto& object : test::EveryKind()) {
    if (!object->header.name.empty()) {
      EXPECT_EQ(UsesOf(*object), expected.at(object->header.name))
        << object->header.name;
    }
  }
}

TEST(ReferencesTest, PartsAreEverythingWithAnOidButColumns) {
  const std::map<std::string, Oids> expected{
    {"orders", Numbers({102, 104, 105, 106, 107, 108})},
    {"ids", Numbers({112, 113, 114})},
    {"mood", Numbers({120, 130})},
  };
  for (const auto& object : test::EveryKind()) {
    const auto parts = expected.find(object->header.name);
    EXPECT_EQ(PartsOf(*object),
              parts == expected.end() ? Oids{} : parts->second)
      << object->header.name;
  }
}

TEST(ReferencesTest, NothingInATreeIsLeftOut) {
  const auto table = Make<TableDefinition>(Stored(1), Stored(2), "t");
  auto inner = std::make_unique<duckdb::SelectStatement>();
  inner->node =
    test::Select(test::Listed(test::Call("f", Stored(3), {})),
                 test::TableOf(*table, "s", {{.column = Stored(4)}}))
      ->Copy();
  auto subquery = std::make_unique<duckdb::SubqueryExpression>();
  subquery->SubqueryMutable() = std::move(inner);
  auto type = std::make_unique<duckdb::TypeExpression>(
    duckdb::QualifiedName{"mood"},
    std::vector<std::unique_ptr<duckdb::ParsedExpression>>{});
  type->reference.oid = Stored(5);
  auto cast = std::make_unique<duckdb::CastExpression>(std::move(type),
                                                       std::move(subquery));
  EXPECT_EQ(UsesOf(*cast), Numbers({1, 3, 4, 5}));
}

TEST(ReferencesTest, TypesInsideOfTypes) {
  const auto named = [](Oid oid) {
    return LogicalType{LogicalType::INTEGER}.WithOid(oid, "t");
  };
  EXPECT_EQ(UsesOf(LogicalType::LIST(LogicalType::STRUCT({
              {"a", named(Stored(1))},
              {"b", LogicalType::MAP(named(Stored(2)), LogicalType::DATE)},
            }))),
            Numbers({1, 2}));
  EXPECT_EQ(UsesOf(LogicalType::LIST(LogicalType::INTEGER)), Oids{});
}

TEST(ReferencesTest, ANewRowTypeReachesEveryTypeThatHoldsIt) {
  const auto row = [](std::string_view column) {
    return LogicalType::STRUCT(
             {{duckdb::Identifier{column}, LogicalType::INTEGER}})
      .WithOid(Stored(1), "t", Stored(2));
  };
  const auto column_of = [](const LogicalType& type) -> std::string_view {
    return duckdb::StructType::GetChildName(type, 0);
  };
  FunctionDefinition function;
  function.parameters = {{
    .name = "a",
    .type = LogicalType::LIST(LogicalType::STRUCT({{"x", row("before")}})),
  }};
  function.result = {{.type = row("before")}};
  function.body = StoredExpression{test::Call("f", Stored(5), {})};
  const auto object = Make(Stored(3), Stored(4), "f", std::move(function));
  EXPECT_EQ(UsesInTrees(*object), Numbers({5}));
  EXPECT_FALSE(
    Retyped(*object, LogicalType{LogicalType::DATE}.WithOid(Stored(9), "d")));

  const auto retyped = Retyped(*object, row("after"));
  ASSERT_TRUE(retyped);
  const auto& now = static_cast<const FunctionDefinition&>(*retyped);
  EXPECT_EQ(column_of(now.result.front().type), "after");
  EXPECT_EQ(column_of(duckdb::StructType::GetChildType(
              duckdb::ListType::GetChildType(*now.parameters.front().type), 0)),
            "after");
}

TEST(ReferencesTest, AVersionFindsWhoRefersToAnObjectOrItsPart) {
  const auto version = test::VersionOf(test::EveryKind());
  const auto referring = [&](Oid oid) {
    std::set<std::pair<Kind, Oid>> found;
    version->ForEachReference(oid, [&](const ReferenceKey& key) {
      found.emplace(key.kind, key.object);
    });
    return found;
  };
  EXPECT_EQ(referring(Stored(100)), (std::set<std::pair<Kind, Oid>>{
                                      {Kind::View, Stored(27)},
                                      {Kind::Sequence, Stored(10)},
                                      {Kind::Index, Stored(12)},
                                      {Kind::Trigger, Stored(29)},
                                    }));
  EXPECT_EQ(referring(Stored(7)), referring(Stored(100)));
  EXPECT_EQ(referring(Stored(11)),
            (std::set<std::pair<Kind, Oid>>{{Kind::Index, Stored(12)}}));
}

}  // namespace
}  // namespace sdb::catalog
