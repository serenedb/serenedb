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
#include <span>
#include <string>
#include <tuple>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/catalog/names.hpp"
#include "tests/server/catalog/every_kind.hpp"
#include "tests/server/catalog/objects.hpp"

namespace sdb::catalog {
namespace {

using duckdb::LogicalType;
using test::Make;
using test::MakeColumn;
using test::Stored;

using Name = std::tuple<Oid, NameSet, std::string, Oid>;

std::string FirstPart(const std::string& name) {
  return name.substr(0, name.find('\0'));
}

TEST(NamesTest, EveryObjectHasItsNames) {
  using enum NameSet;
  constexpr auto kDatabase = Stored(5);
  constexpr auto kSchema = Stored(6);
  constexpr auto kTable = Stored(7);
  const std::map<std::string, std::vector<Name>> expected{
    {"alice", {{0, Roles, "alice", Stored(1)}}},
    {"fast", {{0, Tablespaces, "fast", Stored(3)}}},
    {"bucket", {{0, Secrets, "bucket", Stored(4)}}},
    {"shop", {{0, Places, "shop", kDatabase}}},
    {"lake", {{0, Places, "lake", Stored(23)}}},
    {"origin", {{0, Origins, "origin", Stored(25)}}},
    {"public", {{kDatabase, Schemas, "public", kSchema}}},
    {"feed", {{kDatabase, Subscriptions, "feed", Stored(26)}}},
    {"orders",
     {
       {kSchema, Relations, "orders", kTable},
       {kSchema, Types, "orders", Stored(107)},
       {kSchema, Relations, "orders_pkey", Stored(102)},
     }},
    {"ids",
     {
       {kSchema, Relations, "ids", Stored(27)},
       {kSchema, Types, "ids", Stored(113)},
     }},
    {"numbers", {{kSchema, Relations, "numbers", Stored(10)}}},
    {"mood", {{kSchema, Types, "mood", Stored(8)}}},
    {"double", {{kSchema, Functions, "double", Stored(9)}}},
    {"words", {{kSchema, Dictionaries, "words", Stored(11)}}},
    {"nightly", {{kSchema, Jobs, "nightly", Stored(28)}}},
    {"orders_body", {{kSchema, Relations, "orders_body", Stored(12)}}},
    {"audit", {{kTable, Triggers, "audit", Stored(29)}}},
  };
  for (const auto& object : test::EveryKind()) {
    const auto& header = object->header;
    std::vector<Name> names;
    for (const auto& [key, oid] : NamesOf(*object, kSchema)) {
      names.emplace_back(key.scope, key.set, FirstPart(key.name), oid);
    }
    if (header.name.empty()) {
      EXPECT_EQ(names.size(), 1);
      continue;
    }
    EXPECT_EQ(names, expected.at(header.name)) << header.name;
  }
}

TEST(NamesTest, ACompositeTypeIsARelationToo) {
  TypeDefinition type;
  type.type = LogicalType::STRUCT({{"a", LogicalType::INTEGER}});
  const auto names =
    NamesOf(*Make(Stored(1), Stored(2), "pair", std::move(type)), 0);
  ASSERT_EQ(names.size(), 2);
  EXPECT_EQ(names[0].key.set, NameSet::Types);
  EXPECT_EQ(names[1].key.set, NameSet::Relations);
}

TEST(NamesTest, FunctionsDifferByTheirInputs) {
  using Mode = Parameter::Mode;
  const auto named = [](std::vector<Parameter> parameters) {
    return FunctionName("f", parameters);
  };
  const auto of = [&](LogicalType type) {
    return named({{.name = "x", .type = std::move(type)}});
  };
  const auto mood = [](Oid oid, std::string name) {
    return LogicalType{duckdb::LogicalTypeId::VARCHAR}.WithOid(oid,
                                                               std::move(name));
  };
  EXPECT_EQ(of(LogicalType::INTEGER),
            named({
              {.name = "other", .type = LogicalType::INTEGER},
              {.name = "r", .type = LogicalType::DATE, .mode = Mode::Out},
              {.name = "t", .type = LogicalType::DATE, .mode = Mode::Table},
            }));
  EXPECT_NE(of(LogicalType::INTEGER), of(LogicalType::BIGINT));
  EXPECT_NE(of(LogicalType::INTEGER), named({}));
  EXPECT_NE(of(LogicalType::INTEGER), named({{.name = "x"}}));
  EXPECT_NE(of(LogicalType::LIST(LogicalType::INTEGER)),
            of(LogicalType::INTEGER));
  EXPECT_NE(of(LogicalType::LIST(LogicalType::INTEGER)),
            of(LogicalType::LIST(LogicalType::BIGINT)));
  EXPECT_EQ(of(mood(Stored(1), "mood")), of(mood(Stored(1), "renamed")));
  EXPECT_NE(of(mood(Stored(1), "mood")), of(mood(Stored(2), "mood")));
  EXPECT_NE(of(LogicalType::STRUCT({{"a", LogicalType::INTEGER}})),
            of(LogicalType::STRUCT({{"b", LogicalType::INTEGER}})));
  constexpr std::span<const LogicalType> kNoTypes;
  EXPECT_NE(FunctionName("f", kNoTypes), FunctionName("g", kNoTypes));
}

class NewNamesTest : public ::testing::Test {
 protected:
  static constexpr auto kDatabase = Stored(1);
  static constexpr auto kSchema = Stored(2);

  static TableDefinition Table() {
    TableDefinition table;
    table.columns = {MakeColumn(Stored(11), "id")};
    table.row_type = Stored(12);
    return table;
  }

  static FunctionDefinition Function(LogicalType type) {
    FunctionDefinition function;
    function.parameters = {{.name = "x", .type = std::move(type)}};
    return function;
  }

  void Expect(const ObjectPtr& object, int code, std::string_view text) const {
    try {
      CheckNewNames(_view, *object);
      EXPECT_EQ(code, 0) << text;
    } catch (const irs::SqlException& error) {
      EXPECT_EQ(error.error().errcode, code) << error.message();
      EXPECT_EQ(error.message(), text);
    }
  }

  const VersionPtr _version = test::VersionOf({
    Make<DatabaseDefinition>(kDatabase, 0, "shop"),
    Make<ServerDefinition>(Stored(3), 0, "lake"),
    Make<SchemaDefinition>(kSchema, kDatabase, "public"),
    Make<SchemaDefinition>(Stored(4), kDatabase, "sales"),
    Make(Stored(10), kSchema, "orders", Table()),
    Make(Stored(13), kSchema, "f", Function(LogicalType::INTEGER)),
    Make<TriggerDefinition>(Stored(14), Stored(10), "audit"),
    Make<DictionaryDefinition>(Stored(15), kSchema, "words"),
  });
  const CatalogView _view{_version, std::make_shared<const CatalogVersion>(),
                          _version};
};

TEST_F(NewNamesTest, TakenNamesAreRefused) {
  constexpr auto kNew = Stored(100);
  TypeDefinition type;
  type.type = LogicalType::INTEGER;
  Expect(Make<SequenceDefinition>(kNew, kSchema, "orders"),
         ERRCODE_DUPLICATE_TABLE, "relation \"orders\" already exists");
  Expect(Make<SequenceDefinition>(kNew, Stored(4), "orders"), 0, "");
  Expect(Make(kNew, kSchema, "orders", type), ERRCODE_DUPLICATE_OBJECT,
         "type \"orders\" already exists");
  Expect(Make(kNew, kSchema, "f", Function(LogicalType::INTEGER)),
         ERRCODE_DUPLICATE_FUNCTION,
         "function \"f\" already exists with same argument types");
  Expect(Make(kNew, kSchema, "f", Function(LogicalType::BIGINT)), 0, "");
  Expect(Make<TriggerDefinition>(kNew, Stored(10), "audit"),
         ERRCODE_DUPLICATE_OBJECT,
         "trigger \"audit\" for relation \"orders\" already exists");
  Expect(Make<SchemaDefinition>(kNew, kDatabase, "public"),
         ERRCODE_DUPLICATE_SCHEMA, "schema \"public\" already exists");
  Expect(Make<DatabaseDefinition>(kNew, 0, "lake"), ERRCODE_DUPLICATE_OBJECT,
         "server \"lake\" already exists");
  Expect(Make<DictionaryDefinition>(kNew, kSchema, "words"),
         ERRCODE_DUPLICATE_OBJECT,
         "text search dictionary \"words\" already exists");
  Expect(Make(Stored(10), kSchema, "orders", Table()), 0, "");
}

TEST_F(NewNamesTest, ReservedNamesAreRefused) {
  constexpr auto kNew = Stored(100);
  Expect(Make<SchemaDefinition>(kNew, kDatabase, "pg_mine"),
         ERRCODE_RESERVED_NAME, "unacceptable schema name \"pg_mine\"");
  Expect(Make<SchemaDefinition>(kNew, kDatabase, "information_schema"),
         ERRCODE_DUPLICATE_SCHEMA,
         "schema \"information_schema\" already exists");
  Expect(Make<DatabaseDefinition>(kNew, 0, "pg_temp"), ERRCODE_RESERVED_NAME,
         "unacceptable database name \"pg_temp\"");
  Expect(Make<TablespaceDefinition>(kNew, 0, "pg_fast"), ERRCODE_RESERVED_NAME,
         "unacceptable tablespace name \"pg_fast\"");
  Expect(Make<RoleDefinition>(kNew, 0, "public"), ERRCODE_RESERVED_NAME,
         "role name \"public\" is reserved");
  Expect(Make<RoleDefinition>(kNew, 0, "pg_me"), ERRCODE_RESERVED_NAME,
         "role name \"pg_me\" is reserved");
  Expect(Make<DatabaseDefinition>(kNew, 0, "pg_data"), 0, "");
}

}  // namespace
}  // namespace sdb::catalog
