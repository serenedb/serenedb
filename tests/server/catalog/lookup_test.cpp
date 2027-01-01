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
#include <absl/strings/str_join.h>
#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/error/sql_exception.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/catalog/lookup.hpp"
#include "tests/server/catalog/objects.hpp"
#include "tests/server/engine_context.hpp"

namespace sdb::catalog {
namespace {

using duckdb::LogicalType;
using test::Make;
using test::MakeColumn;
using test::MakeObject;
using test::OfSession;

constexpr uint32_t kUnknownToTheEngine = 1'000'000;

constexpr Oid Stored(uint32_t number) noexcept {
  return test::Stored(kUnknownToTheEngine + number);
}

constexpr auto kAlice = Stored(1);
constexpr auto kShop = Stored(10);
constexpr auto kOther = Stored(20);
constexpr auto kLocked = Stored(30);
constexpr auto kMine = OfSession(10);

ObjectPtr Table(Oid oid, Oid schema, std::string name,
                Oid owner = kBootstrapRole) {
  TableDefinition table;
  table.columns = {MakeColumn(oid + 1'000, "id")};
  table.row_type = oid + 2'000;
  return Make(oid, schema, std::move(name), std::move(table), owner);
}

ObjectPtr Function(Oid oid, Oid schema, std::string name,
                   std::vector<Parameter> parameters) {
  FunctionDefinition function;
  function.parameters = std::move(parameters);
  return Make(oid, schema, std::move(name), std::move(function));
}

ObjectPtr Schema(Oid oid, Oid database, std::string name, AclMode rights) {
  auto schema = MakeObject<SchemaDefinition>(oid, database, std::move(name));
  schema.header.grants_given = true;
  schema.header.grants = {{.role = kPublic, .rights = rights}};
  return std::make_shared<const Object>(std::move(schema));
}

ObjectPtr Role(Oid oid, std::string name, RoleOption options) {
  RoleDefinition role;
  role.options = options;
  return Make(oid, 0, std::move(name), std::move(role), 0);
}

Parameter Int(std::string name, bool has_default = false) {
  Parameter parameter{.name = std::move(name), .type = LogicalType::INTEGER};
  if (has_default) {
    parameter.default_value = duckdb::ConstantExpression::Integer(1);
  }
  return parameter;
}

VersionPtr StoredObjects() {
  TypeDefinition mood;
  mood.type = LogicalType::VARCHAR;
  auto string = mood;
  auto text = mood;
  TableDefinition with_key;
  with_key.columns = {MakeColumn(Stored(60), "id")};
  with_key.constraints = {{
    .oid = Stored(61),
    .index = Stored(62),
    .type = Constraint::Type::Primary,
    .name = "keyed_pkey",
    .columns = {Stored(60)},
  }};
  auto locked = MakeObject<DatabaseDefinition>(kLocked, 0, "locked");
  locked.header.grants_given = true;
  return test::VersionOf({
    Role(kBootstrapRole, "postgres", RoleOption::Superuser),
    Role(kAlice, "alice", RoleOption::Login),
    Make<DatabaseDefinition>(kShop, 0, "shop"),
    Schema(Stored(11), kShop, "public", AclMode::Usage | AclMode::Create),
    Schema(Stored(12), kShop, "sales", AclMode::Usage),
    Schema(Stored(13), kShop, "alice", AclMode::Usage),
    Schema(Stored(14), kShop, "closed", AclMode::Create),
    Schema(Stored(15), kShop, "unseen", AclMode::NoRights),
    Table(Stored(40), Stored(11), "orders", kAlice),
    Table(Stored(41), Stored(12), "orders", kAlice),
    Table(Stored(42), Stored(12), "items", kAlice),
    Table(Stored(43), Stored(13), "diary", kAlice),
    Table(Stored(44), Stored(14), "hidden", kAlice),
    Table(Stored(45), Stored(15), "hidden", kAlice),
    Table(Stored(46), Stored(11), "private"),
    Make(Stored(47), Stored(11), "keyed", std::move(with_key), kAlice),
    Make(Stored(48), Stored(11), "mood", std::move(mood), kAlice),
    Make(Stored(53), Stored(11), "string", std::move(string), kAlice),
    Make(Stored(54), Stored(11), "text", std::move(text), kAlice),
    Make<DictionaryDefinition>(Stored(49), Stored(12), "words"),
    Function(Stored(50), Stored(11), "f", {Int("a")}),
    Function(Stored(51), Stored(12), "f", {Int("a"), Int("b", true)}),
    Function(Stored(52), Stored(12), "f", {Int("a"), Int("b"), Int("c")}),
    Make<DatabaseDefinition>(kOther, 0, "other"),
    Schema(Stored(21), kOther, "public", AclMode::Usage),
    Table(Stored(22), Stored(21), "orders", kAlice),
    std::make_shared<const Object>(std::move(locked)),
    Schema(Stored(31), kLocked, "public", AclMode::Usage),
    Table(Stored(32), Stored(31), "orders", kAlice),
  });
}

VersionPtr SessionObjects() {
  constexpr auto kTemporary = OfSession(1);
  return test::VersionOf({
    Make<SchemaDefinition>(kTemporary, 0, "pg_temp", {}, kAlice),
    Table(OfSession(2), kTemporary, "items", kAlice),
    Make<DictionaryDefinition>(OfSession(3), kTemporary, "words", {}, kAlice),
    Function(OfSession(4), kTemporary, "mine", {}),
    Make<DatabaseDefinition>(kMine, 0, "other", {}, kAlice),
    Make<SchemaDefinition>(OfSession(11), kMine, "public", {}, kAlice),
    Table(OfSession(12), OfSession(11), "notes", kAlice),
  });
}

class LookupTest : public ::testing::Test {
 protected:
  static Lookup In(const CatalogView& view, std::string_view path,
                   Oid place = kShop, bool session_objects = true) {
    const auto* alice = view.Role(kAlice, kShop);
    return {
      sdb::test::EngineContext(),
      view,
      {
        .place = place,
        .path = test::Path(path),
        .user_schema_role = kAlice,
        .session_objects = session_objects,
      },
      {.lookups = alice, .privileges = alice, .current_user = alice},
    };
  }

  Lookup With(std::string_view path, Oid place = kShop,
              bool session_objects = true) const {
    return In(_view, path, place, session_objects);
  }

  std::string NameOf(const Object* object) const {
    return object ? Printer{_view, 0}.Name(*object) : "-";
  }

  template<typename Ask>
  std::string Answer(Ask&& ask) const {
    try {
      return ask();
    } catch (const irs::SqlException& error) {
      const auto& data = error.Error();
      return absl::StrJoin({data.errmsg, data.errdetail, data.errhint}, "|");
    }
  }

  std::string Relation(const Lookup& names, std::string_view text) const {
    const auto name = duckdb::QualifiedName::Parse(text);
    return Answer([&] {
      const auto found = names.FindRelation({.name = name});
      if (!found) {
        return NameOf(nullptr);
      }
      const auto* local = std::get_if<LocalRelation>(&*found);
      return NameOf(local ? local->object
                          : std::get<SystemRelation>(*found).object);
    });
  }

  static duckdb::QualifiedName Written(NameSet set, std::string_view text) {
    return set == NameSet::Schemas ? duckdb::QualifiedName::SchemaFromParts(
                                       *duckdb::QualifiedName::SplitParts(text))
                                   : duckdb::QualifiedName::Parse(text);
  }

  std::string Any(const Lookup& names, NameSet set,
                  std::string_view text) const {
    const auto name = Written(set, text);
    return Answer([&] { return NameOf(names.Find(set, {.name = name})); });
  }

  std::string Functions(const Lookup& names, std::string_view text,
                        const ArgumentNames& arguments) const {
    const auto name = duckdb::QualifiedName::Parse(text);
    return Answer([&] {
      return absl::StrJoin(names.FindFunctions({.name = name}, arguments), " ",
                           [&](std::string* out, const Object* function) {
                             absl::StrAppend(
                               out, Printer{_view, kShop}.Signature(*function));
                           });
    });
  }

  std::string Target(const Lookup& names, std::string_view text,
                     bool temporary = false) const {
    const auto name = duckdb::QualifiedName::Parse(text);
    return Answer([&] {
      const auto target = names.WhereToCreate({.name = name}, temporary);
      return NameOf(_view.Find(target.schema).get());
    });
  }

  std::string Error(const Lookup& names, NameSet set,
                    std::string_view text) const {
    const auto name = Written(set, text);
    return Answer([&] -> std::string {
      if (set == NameSet::Relations) {
        static_cast<void>(names.GetRelation({.name = name}));
      } else {
        static_cast<void>(names.Get(set, {.name = name}));
      }
      return "found";
    });
  }

  const CatalogView _view{StoredObjects(), SessionObjects(), StoredObjects()};
};

struct NameAndAnswer {
  std::string_view path;
  std::string_view name;
  std::string_view answer;
};

TEST_F(LookupTest, Relations) {
  for (const auto& [path, name, answer] : std::vector<NameAndAnswer>{
         {"public, sales", "orders", "shop.public.orders"},
         {"sales, public", "orders", "shop.sales.orders"},
         {"public, sales", "items", "pg_temp.items"},
         {"public, sales, pg_temp", "items", "shop.sales.items"},
         {"", "items", "pg_temp.items"},
         {"", "orders", "-"},
         {"public", "sales.orders", "shop.sales.orders"},
         {"public", "sales.items", "shop.sales.items"},
         {"public", "pg_temp.items", "pg_temp.items"},
         {"public", "pg_temp.orders", "-"},
         {"\"$user\"", "diary", "shop.alice.diary"},
         {"nowhere, closed, unseen, public", "orders", "shop.public.orders"},
         {"closed", "hidden", "-"},
         {"public", "closed.hidden", "permission denied for schema closed||"},
         {"public", "unseen.hidden", "-"},
         {"public", "private", "-"},
         {"public", "keyed_pkey", "shop.public.keyed"},
         {"public", "other.public.orders", "-"},
         {"public", "other.public.notes", "pg_temp.other.public.notes"},
         {"public, pg_temp", "other.public.orders", "other.public.orders"},
         {"public, pg_temp", "other.public.notes", "-"},
         {"public", "pg_temp.other.public.notes", "pg_temp.other.public.notes"},
         {"public", "pg_temp.shop.public.orders", "-"},
         {"public", "shop.sales.items", "shop.sales.items"},
         {"public", "locked.public.orders", "-"},
         {"public", "other.orders", "-"},
         {"other.public, public", "notes", "pg_temp.other.public.notes"},
       }) {
    EXPECT_EQ(Relation(With(path), name), answer) << path << ": " << name;
  }
}

TEST_F(LookupTest, WithoutSessionObjectsOnlyTheirPrefixFindsThem) {
  const auto names = With("public, sales", kShop, false);
  EXPECT_EQ(Relation(names, "items"), "shop.sales.items");
  EXPECT_EQ(Relation(names, "pg_temp.items"), "pg_temp.items");
  EXPECT_EQ(Relation(names, "other.public.orders"), "other.public.orders");
}

TEST_F(LookupTest, WithoutACurrentPlace) {
  const auto names = With("public, pg_temp", 0);
  EXPECT_EQ(Relation(names, "items"), "pg_temp.items");
  EXPECT_EQ(Relation(names, "shop.public.orders"), "shop.public.orders");
  EXPECT_EQ(Error(names, NameSet::Relations, "public.orders"),
            "relation \"public.orders\" does not exist|This session has no "
            "current database.|Create a database with CREATE DATABASE and "
            "choose it with USE.");
}

TEST_F(LookupTest, AnotherCurrentPlaceNeedsConnect) {
  EXPECT_EQ(Relation(With("public", kOther), "orders"), "other.public.orders");
  const auto names = With("nowhere, public", kLocked);
  EXPECT_EQ(Relation(names, "orders"), "-");
  EXPECT_EQ(Relation(names, "public.orders"), "-");
  EXPECT_EQ(Relation(names, "items"), "pg_temp.items");
  EXPECT_EQ(Relation(names, "shop.public.orders"), "shop.public.orders");
  constexpr std::string_view kDenied =
    "permission denied for database locked||";
  EXPECT_EQ(Error(names, NameSet::Relations, "orders"), kDenied);
  EXPECT_EQ(Error(names, NameSet::Relations, "public.orders"), kDenied);
  EXPECT_EQ(Error(names, NameSet::Schemas, "public"), kDenied);
  EXPECT_EQ(Error(names, NameSet::Roles, "bob"),
            "role \"bob\" does not exist||");
  EXPECT_EQ(
    Error(names, NameSet::Relations, "pg_temp.orders"),
    "relation \"pg_temp.orders\" does not exist||Did you mean \"items\"?");
  EXPECT_EQ(Target(names, "t"), kDenied);
  EXPECT_EQ(Target(names, "public.t"), kDenied);
  EXPECT_EQ(Target(names, "t", true), "pg_temp");
}

TEST_F(LookupTest, OtherSets) {
  const auto names = With("public, sales");
  EXPECT_EQ(Any(names, NameSet::Types, "mood"), "shop.public.mood");
  EXPECT_EQ(Any(names, NameSet::Types, "_mood"), "-");
  EXPECT_EQ(Any(names, NameSet::Types, "orders"), "shop.public.orders");
  EXPECT_EQ(Any(names, NameSet::Dictionaries, "words"), "shop.sales.words");
  EXPECT_EQ(Any(With("public"), NameSet::Dictionaries, "words"),
            "pg_temp.words");
  EXPECT_EQ(Any(names, NameSet::Schemas, "sales"), "shop.sales");
  EXPECT_EQ(Any(names, NameSet::Schemas, "other.public"),
            "pg_temp.other.public");
  EXPECT_EQ(Any(names, NameSet::Schemas, "unseen"), "-");
  EXPECT_EQ(Any(names, NameSet::Places, "other"), "pg_temp.other");
  EXPECT_EQ(Any(With("public, pg_temp"), NameSet::Places, "other"), "other");
  EXPECT_EQ(Any(names, NameSet::Places, "locked"), "-");
  EXPECT_EQ(Any(names, NameSet::Roles, "alice"), "alice");
  EXPECT_EQ(Any(names, NameSet::Roles, "pg_read_all_data"), "pg_read_all_data");
  EXPECT_EQ(Any(names, NameSet::Tablespaces, "pg_default"), "pg_default");
}

TEST_F(LookupTest, ArraysAreNamedAfterTheirElements) {
  const auto type = [&](std::string_view path, std::string_view text) {
    const auto name = duckdb::QualifiedName::Parse(text);
    const auto found = With(path).FindType({.name = name});
    return absl::StrCat(NameOf(found.object), found.array ? "[]" : "");
  };
  EXPECT_EQ(type("public", "mood"), "shop.public.mood");
  EXPECT_EQ(type("public", "_mood"), "shop.public.mood[]");
  EXPECT_EQ(type("sales, public", "_mood"), "shop.public.mood[]");
  EXPECT_EQ(type("sales", "public._orders"), "shop.public.orders[]");
  EXPECT_EQ(type("sales", "_mood"), "-");
  EXPECT_EQ(type("public", "_text"), "text[]");
  EXPECT_EQ(type("public", "_string"), "shop.public.string[]");
  EXPECT_EQ(type("sales", "_string"), "string[]");
  EXPECT_EQ(type("public", "__mood"), "-");
  EXPECT_EQ(type("public", "_"), "-");
}

TEST_F(LookupTest, BuiltinTypesThatPostgresLacksComeLast) {
  const auto type = [&](std::string_view path, std::string_view name) {
    return Any(With(path), NameSet::Types, name);
  };
  EXPECT_EQ(type("public", "string"), "shop.public.string");
  EXPECT_EQ(type("sales", "string"), "string");
  EXPECT_EQ(type("public", "pg_catalog.string"), "string");
  EXPECT_EQ(type("public", "text"), "text");
  EXPECT_EQ(type("public", "public.text"), "shop.public.text");
  EXPECT_EQ(With("public").NameFor(_view.Get(Stored(53))), "string");
  EXPECT_EQ(With("public").NameFor(_view.Get(Stored(54))), "public.text");
}

TEST_F(LookupTest, FunctionsByNumberAndNamesOfArguments) {
  const std::vector<std::string_view> b{"b"};
  const std::vector<std::string_view> d{"d"};
  const auto names = With("public, sales");
  constexpr std::string_view kPublicOne = "public.f(integer)";
  constexpr std::string_view kSales =
    "sales.f(integer, integer) sales.f(integer, integer, integer)";
  const auto both = absl::StrCat(kPublicOne, " ", kSales);
  EXPECT_EQ(Functions(names, "f", {.count = 1}), both);
  EXPECT_EQ(Functions(names, "f", {.count = 2}), kSales);
  EXPECT_EQ(Functions(names, "f", {.count = 2, .names = b}), kSales);
  EXPECT_EQ(Functions(names, "f", {.count = 2, .names = d}), kPublicOne);
  EXPECT_EQ(Functions(names, "f", {.count = 9}), kPublicOne);
  EXPECT_EQ(Functions(names, "f", {}), both);
  EXPECT_EQ(Functions(names, "sales.f", {.count = 1}), kSales);
  EXPECT_EQ(Functions(names, "mine", {.count = 0}), "pg_temp.mine()");
  EXPECT_EQ(Functions(names, "g", {.count = 1}), "");
  const std::vector<LogicalType> two{LogicalType::INTEGER,
                                     LogicalType::INTEGER};
  EXPECT_EQ(Functions(names, "f", {.types = &two}),
            "sales.f(integer, integer)");
  const std::vector<LogicalType> text{LogicalType::VARCHAR};
  EXPECT_EQ(Functions(names, "f", {.types = &text}), "");
}

TEST_F(LookupTest, WhereANewObjectGoes) {
  EXPECT_EQ(Target(With("public, sales"), "t"), "shop.public");
  EXPECT_EQ(Target(With("nowhere, public"), "t"), "shop.public");
  EXPECT_EQ(Target(With("nowhere, pg_temp"), "t"), "pg_temp");
  EXPECT_EQ(Target(With("nowhere"), "t"),
            "no schema has been selected to create in||");
  EXPECT_EQ(Target(With("sales, public"), "t"),
            "permission denied for schema sales||");
  EXPECT_EQ(Target(With("sales"), "public.t"), "shop.public");
  EXPECT_EQ(Target(With("sales"), "closed.t"), "shop.closed");
  EXPECT_EQ(Target(With("public"), "t", true), "pg_temp");
  EXPECT_EQ(Target(With("public"), "pg_temp.t"), "pg_temp");
  EXPECT_EQ(Target(With("public"), "pg_temp.t", true), "pg_temp");
  EXPECT_EQ(Target(With("public"), "public.t", true),
            "cannot create temporary relation in non-temporary schema||");
  EXPECT_EQ(Target(With("public"), "other.public.t", true),
            "pg_temp.other.public");
  EXPECT_EQ(Target(With("public"), "pg_catalog.t"),
            "permission denied to create \"pg_catalog.t\"|System catalog "
            "modifications are currently disallowed.|");
  EXPECT_EQ(
    Target(With("public"), "nowhere.t"),
    absl::StrCat("schema \"nowhere\" does not exist||", kAttachmentHint));
  EXPECT_EQ(Target(With("public"), "\"SALES\".closed"),
            "schema \"SALES\" does not exist||Did you mean \"sales\"?");
  EXPECT_EQ(Target(With("public"), "other.nowhere.t"),
            "schema \"other.nowhere\" does not exist|There is no schema "
            "\"nowhere\" in database \"other\".|");
}

TEST_F(LookupTest, TheSchemasThatThePathLeadsTo) {
  const auto schemas = [](const Lookup& names, bool implicit) {
    return absl::StrJoin(names.SchemasOnPath(implicit), " ",
                         [](std::string* out, const SchemaOnPath& schema) {
                           out->append(schema.name);
                         });
  };
  const auto places = With("other.public, sales").SchemasOnPath(true);
  ASSERT_EQ(places.size(), 4u);
  EXPECT_EQ(places[0].place, 0u);
  EXPECT_EQ(places[1].place, kShop);
  EXPECT_EQ(places[2].place, kMine);
  EXPECT_EQ(places[3].place, kShop);
  EXPECT_EQ(schemas(With("public", kLocked), false), "");
  EXPECT_EQ(schemas(With("nowhere, sales, public, sales"), false),
            "sales public");
  EXPECT_EQ(schemas(With("sales, public"), true),
            "pg_temp pg_catalog sales public");
  EXPECT_EQ(schemas(With("public, pg_catalog, pg_temp"), true),
            "public pg_catalog pg_temp");
  EXPECT_EQ(schemas(With("\"$user\", unseen, closed, other.public"), false),
            "alice public");
  EXPECT_EQ(schemas(With("", kShop, false), true), "pg_catalog");
  EXPECT_EQ(schemas(With("nowhere"), false), "");

  const CatalogView fresh{
    StoredObjects(), std::make_shared<const CatalogVersion>(), StoredObjects()};
  EXPECT_EQ(schemas(In(fresh, "public, pg_temp"), true), "pg_catalog public");
  EXPECT_EQ(schemas(In(fresh, "nowhere, pg_temp, public"), false),
            "pg_temp public");
}

TEST_F(LookupTest, ErrorsSayWhatIsMissing) {
  const auto names = With("public");
  EXPECT_EQ(Error(names, NameSet::Relations, "order"),
            "relation \"order\" does not exist||Did you mean \"orders\"?");
  EXPECT_EQ(Error(names, NameSet::Relations, "diary"),
            "relation \"diary\" does not exist||Did you mean \"alice.diary\"?");
  EXPECT_EQ(
    Error(names, NameSet::Relations, "nowhere.diary"),
    "relation \"nowhere.diary\" does not exist|There is no schema, server or "
    "database \"nowhere\" here.|Did you mean \"alice.diary\"?");
  EXPECT_EQ(Error(names, NameSet::Relations, "lake.sales.orders"),
            absl::StrCat("relation \"lake.sales.orders\" does not exist|There "
                         "is no database or server \"lake\" here.|",
                         kAttachmentHint));
  EXPECT_EQ(Error(names, NameSet::Relations, "other.nowhere.t"),
            "relation \"other.nowhere.t\" does not exist|There is no schema "
            "\"nowhere\" in database \"other\".|");
  EXPECT_EQ(Error(names, NameSet::Relations, "other.notes"),
            "relation \"other.notes\" does not exist||\"other\" is a database. "
            "Write the schema too: other.public.notes.");
  EXPECT_EQ(Error(names, NameSet::Types, "moods"),
            "type \"moods\" does not exist||Did you mean \"mood\"?");
  EXPECT_EQ(
    Error(names, NameSet::Places, "nowhere"),
    absl::StrCat("database \"nowhere\" does not exist||", kAttachmentHint));
  EXPECT_EQ(Error(names, NameSet::Roles, "bob"),
            "role \"bob\" does not exist||");
  EXPECT_EQ(Error(names, NameSet::Schemas, "nowhere"),
            "schema \"nowhere\" does not exist||");
  EXPECT_EQ(Error(names, NameSet::Schemas, "\"Sales\""),
            "schema \"Sales\" does not exist||Did you mean \"sales\"?");
}

TEST_F(LookupTest, TheShortestNameThatLeadsBack) {
  const auto name_of = [&](std::string_view path, Oid oid) {
    return With(path).NameFor(_view.Get(oid));
  };
  EXPECT_EQ(name_of("public, sales", Stored(40)), "orders");
  EXPECT_EQ(name_of("public, sales", Stored(41)), "sales.orders");
  EXPECT_EQ(name_of("sales, public", Stored(41)), "orders");
  EXPECT_EQ(name_of("public", Stored(22)), "other.public.orders");
  EXPECT_EQ(name_of("public", OfSession(2)), "items");
  EXPECT_EQ(name_of("public, sales, pg_temp", OfSession(2)), "pg_temp.items");
  EXPECT_EQ(name_of("public", Stored(12)), "sales");
  EXPECT_EQ(name_of("public", Stored(21)), "other.public");
  EXPECT_EQ(name_of("public", Stored(48)), "mood");
  EXPECT_EQ(name_of("sales", Stored(48)), "public.mood");
  EXPECT_EQ(
    With("public").NameFor(Stored(11), NameSet::Relations, "keyed_pkey"),
    "keyed_pkey");
  EXPECT_EQ(With("sales").NameFor(Stored(11), NameSet::Relations, "keyed_pkey"),
            "public.keyed_pkey");
}

TEST_F(LookupTest, StoredReferencesDoNotLookAtNames) {
  duckdb::SeenRelation seen{.place = "shop", .schema = "old", .name = "gone"};
  const auto get = [&](Oid oid) {
    return Answer([&] {
      const auto relation =
        With("").GetRelation(duckdb::Reference{.oid = oid}, seen, {}, nullptr);
      return NameOf(std::get<LocalRelation>(relation).object);
    });
  };
  EXPECT_EQ(get(Stored(41)), "shop.sales.orders");
  EXPECT_EQ(get(Stored(62)), "shop.public.keyed");
  EXPECT_EQ(get(Stored(900)), "relation \"shop.old.gone\" does not exist||");
}

}  // namespace
}  // namespace sdb::catalog
