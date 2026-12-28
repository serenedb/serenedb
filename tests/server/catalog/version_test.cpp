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
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <map>
#include <random>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/version.hpp"
#include "server/catalog/view.hpp"
#include "tests/server/catalog/objects.hpp"

namespace sdb::catalog {
namespace {

using test::Make;
using test::MakeColumn;
using test::OfSession;
using test::Stored;
using test::VersionOf;

using Objects = std::map<Oid, ObjectPtr>;

struct Contents {
  bool operator==(const Contents&) const = default;

  std::map<std::tuple<Oid, NameSet, std::string>, Oid> names;
  std::map<Oid, Oid> parts;
  std::map<Oid, Oid> columns;
  std::set<std::tuple<Oid, Kind, Oid, Oid>> references;
};

Oid SchemaIn(const Objects& objects, const Object& object) {
  return object.header.kind == Kind::Index
           ? objects.at(object.header.parent)->header.parent
           : object.header.parent;
}

Contents ContentsOf(const Objects& objects) {
  Contents contents;
  for (const auto& [oid, object] : objects) {
    for (const auto& name : NamesOf(*object, SchemaIn(objects, *object))) {
      contents.names.emplace(
        std::tuple{name.key.scope, name.key.set, name.key.name}, name.oid);
    }
    for (const auto part : PartsOf(*object)) {
      contents.parts.emplace(part, oid);
    }
    ForEachColumn(*object, [&](const auto& column) {
      contents.columns.emplace(column.oid, oid);
    });
  }
  for (const auto& [oid, object] : objects) {
    for (const auto& use : UsesOf(*object)) {
      const auto kind = object->header.kind;
      contents.references.emplace(use.referenced, kind, oid, use.part);
      if (const auto owner = contents.parts.find(use.referenced);
          owner != contents.parts.end() && owner->second != oid) {
        contents.references.emplace(owner->second, kind, oid, use.part);
      }
    }
  }
  return contents;
}

class Model {
 public:
  explicit Model(uint32_t seed) : _random{seed}, _database{NewOid()} {
    Put(Make<DatabaseDefinition>(_database, 0, "shop"));
    for (const auto* name : {"public", "sales"}) {
      Put(Make<SchemaDefinition>(NewOid(), _database, name));
    }
  }

  const Objects& Now() const { return _objects; }
  Operations Take() { return std::exchange(_operations, {}); }

  void Step() {
    switch (_random() % 12) {
      case 0:
        Put(Make<SchemaDefinition>(NewOid(), _database, Name()));
        break;
      case 1:
      case 2:
        CreateTable();
        break;
      case 3:
        CreateView();
        break;
      case 4:
        CreateIndex();
        break;
      case 5:
        Change([&](Object& object) { object.header.name = Name(); });
        break;
      case 6:
        Change([&](Object& object) {
          object.header.grants_given = true;
          object.header.grants.push_back({.role = Stored(900'000)});
        });
        break;
      case 7:
        if (_random() % 2 == 0) {
          Move();
        } else {
          AddKey();
        }
        break;
      case 8:
        CreateFunction();
        break;
      case 9:
      case 10:
        Replace();
        break;
      default:
        Drop(Any([](const Object& object) {
          return object.header.kind != Kind::Database;
        }));
    }
  }

 private:
  Oid NewOid() { return Stored(_next_number++); }
  std::string Name() { return absl::StrCat("n", _random() % 40); }

  template<typename Is>
  ObjectPtr Any(Is&& is) {
    std::vector<ObjectPtr> fitting;
    for (const auto& [_, object] : _objects) {
      if (is(*object)) {
        fitting.push_back(object);
      }
    }
    return fitting.empty() ? nullptr : fitting[_random() % fitting.size()];
  }

  ObjectPtr Any(Kind kind) {
    return Any(
      [&](const Object& object) { return object.header.kind == kind; });
  }

  void Put(ObjectPtr object) {
    auto objects = _objects;
    objects.insert_or_assign(object->header.oid, object);
    size_t names = 0;
    for (const auto& [_, other] : objects) {
      names += NamesOf(*other, SchemaIn(objects, *other)).size();
    }
    if (ContentsOf(objects).names.size() == names) {
      _objects = std::move(objects);
      _operations.emplace_back(catalog::Put{std::move(object)});
    }
  }

  template<typename F>
  void Change(F&& change) {
    const auto object =
      Any([](const Object& any) { return any.header.kind != Kind::Database; });
    if (object) {
      auto changed = std::make_shared<Object>(*object);
      change(*changed);
      Put(std::move(changed));
    }
  }

  void CreateTable() {
    const auto schema = Any(Kind::Schema);
    if (!schema) {
      return;
    }
    const auto name = Name();
    const auto oid = NewOid();
    TableDefinition table;
    table.columns.push_back(MakeColumn(NewOid(), "id"));
    table.columns.push_back(MakeColumn(NewOid(), "body"));
    table.row_type = NewOid();
    table.array_type = NewOid();
    Put(Make(oid, schema->header.oid, name, std::move(table)));
  }

  void AddKey() {
    const auto object = Any(Kind::Table);
    if (!object) {
      return;
    }
    auto table = object->As<TableDefinition>();
    if (_random() % 3 == 0) {
      const auto contents = ContentsOf(_objects);
      std::erase_if(table.constraints, [&](const Constraint& key) {
        return absl::c_none_of(contents.references, [&](const auto& use) {
          return std::get<0>(use) == key.index;
        });
      });
    } else {
      table.constraints.push_back({
        .oid = NewOid(),
        .index = NewOid(),
        .type = Constraint::Type::Unique,
        .name = Name(),
        .columns = {table.columns.front().oid},
      });
    }
    auto changed = std::make_shared<Object>(*object);
    changed->definition =
      std::make_shared<const TableDefinition>(std::move(table));
    Put(std::move(changed));
  }

  StoredQuery QueryOver(const Object& relation) {
    const auto& table = relation.As<TableDefinition>();
    const auto& column = table.columns.front();
    auto outputs =
      test::Listed(test::ColumnRef({duckdb::Identifier{column.name}}));
    const auto name = [&](Oid part) {
      auto named = duckdb::ConstantExpression::String("a part");
      named->GetLiteralMutable().named_oid = part;
      outputs.push_back(std::move(named));
    };
    if (_random() % 2 == 0) {
      name(table.row_type);
    }
    if (!table.constraints.empty() && _random() % 2 == 0) {
      name(table.constraints[_random() % table.constraints.size()].index);
    }
    return test::Select(
      std::move(outputs),
      test::TableOf(relation, "any",
                    {{.name = column.name, .column = column.oid}}));
  }

  void CreateFunction() {
    const auto schema = Any(Kind::Schema);
    const auto table = Any(Kind::Table);
    if (!schema || !table) {
      return;
    }
    FunctionDefinition function;
    const auto row_type = table->As<TableDefinition>().row_type;
    function.parameters = {
      {.name = "o",
       .type = duckdb::LogicalType{duckdb::LogicalType::VARCHAR}.WithOid(
         row_type, table->header.name)}};
    function.body = std::vector{QueryOver(*table)};
    const auto name = Name();
    Put(Make(NewOid(), schema->header.oid, name, std::move(function)));
  }

  void Replace() {
    const auto object = Any([](const Object& any) {
      return any.header.kind == Kind::View || any.header.kind == Kind::Function;
    });
    const auto table = Any(Kind::Table);
    if (!object || !table) {
      return;
    }
    auto replaced = std::make_shared<Object>(*object);
    if (const auto* view = object->If<ViewDefinition>()) {
      auto changed = *view;
      changed.query = QueryOver(*table);
      replaced->definition =
        std::make_shared<const ViewDefinition>(std::move(changed));
    } else {
      auto changed = object->As<FunctionDefinition>();
      changed.body = _random() % 2 == 0
                       ? FunctionDefinition{}.body
                       : decltype(changed.body){std::vector{QueryOver(*table)}};
      replaced->definition =
        std::make_shared<const FunctionDefinition>(std::move(changed));
    }
    Put(std::move(replaced));
  }

  void CreateView() {
    const auto schema = Any(Kind::Schema);
    const auto table = Any(Kind::Table);
    if (!schema || !table) {
      return;
    }
    const auto& column = table->As<TableDefinition>().columns.front();
    ViewDefinition view;
    view.query = QueryOver(*table);
    view.columns.push_back({.oid = NewOid(), .name = column.name});
    view.rule = NewOid();
    view.row_type = NewOid();
    view.array_type = NewOid();
    const auto name = Name();
    Put(Make(NewOid(), schema->header.oid, name, std::move(view)));
  }

  void CreateIndex() {
    const auto table = Any(Kind::Table);
    if (!table) {
      return;
    }
    IndexDefinition index;
    index.keys.push_back(
      {.column = table->As<TableDefinition>().columns.back().oid});
    const auto name = Name();
    Put(Make(NewOid(), table->header.oid, name, std::move(index)));
  }

  void Move() {
    const auto table = Any(Kind::Table);
    const auto schema = Any(Kind::Schema);
    if (!table || !schema) {
      return;
    }
    auto moved = std::make_shared<Object>(*table);
    moved->header.parent = schema->header.oid;
    Put(std::move(moved));
  }

  void Drop(const ObjectPtr& object) {
    if (!object) {
      return;
    }
    const auto oid = object->header.oid;
    for (;;) {
      const auto contents = ContentsOf(_objects);
      const auto user = absl::c_find_if(contents.references, [&](auto& key) {
        return std::get<0>(key) == oid && std::get<2>(key) != oid;
      });
      if (user == contents.references.end()) {
        break;
      }
      Drop(ObjectPtr{_objects.at(std::get<2>(*user))});
    }
    _objects.erase(oid);
    _operations.emplace_back(catalog::Drop{oid});
  }

  std::mt19937 _random;
  uint32_t _next_number = 1;
  Oid _database;
  Objects _objects;
  Operations _operations;
};

class VersionTest : public ::testing::TestWithParam<uint32_t> {
 protected:
  void Check(const CatalogVersion& version, const Objects& objects) {
    size_t count = 0;
    version.ForEach([&](const ObjectPtr& object) {
      ++count;
      const auto it = objects.find(object->header.oid);
      ASSERT_TRUE(it != objects.end() && it->second == object);
    });
    ASSERT_EQ(count, objects.size());
    const auto expected = ContentsOf(objects);
    for (const auto& [name, _] : expected.names) {
      _names.insert(name);
    }
    for (const auto& [part, _] : expected.parts) {
      _oids.insert(part);
    }
    for (const auto& [column, _] : expected.columns) {
      _oids.insert(column);
    }
    for (const auto& key : expected.references) {
      _oids.insert(std::get<0>(key));
    }
    Contents found;
    for (const auto& name : _names) {
      const auto& [scope, set, text] = name;
      if (const auto oid = version.Find(NameView{scope, set, text})) {
        found.names.emplace(name, oid);
      }
    }
    for (const auto oid : _oids) {
      if (const auto owner = version.ObjectOfPart(oid)) {
        found.parts.emplace(oid, owner);
      }
      if (const auto& relation = version.HoldingColumn(oid)) {
        found.columns.emplace(oid, relation->header.oid);
      }
      version.ForEachReference(oid, [&](const ReferenceKey& key) {
        found.references.emplace(key.referenced, key.kind, key.object,
                                 key.part);
      });
    }
    ASSERT_EQ(found, expected);
  }

  std::set<std::tuple<Oid, NameSet, std::string>> _names;
  std::set<Oid> _oids;
};

TEST_P(VersionTest, KeepsTheMapsOfAPlainModel) {
  Model model{GetParam()};
  std::mt19937 random{GetParam()};
  VersionPtr version = std::make_shared<const CatalogVersion>();
  std::vector<std::pair<VersionPtr, Objects>> kept;
  for (uint32_t commit = 0; commit != 150; ++commit) {
    for (uint32_t left = 1 + random() % 5; left != 0; --left) {
      model.Step();
    }
    version = version->With(model.Take());
    ASSERT_NO_FATAL_FAILURE(Check(*version, model.Now()));
    if (commit % 20 == 0) {
      kept.emplace_back(version, model.Now());
    }
  }
  for (const auto& [old, objects] : kept) {
    ASSERT_NO_FATAL_FAILURE(Check(*old, objects));
  }
}

INSTANTIATE_TEST_SUITE_P(Seeds, VersionTest, ::testing::Range(1U, 9U));

class ConcurrentVersionTest : public ::testing::Test {
 protected:
  static constexpr auto kSchema = Stored(1);
  static constexpr auto kTable = Stored(2);
  static constexpr auto kColumn = Stored(3);
  static constexpr auto kDropped = Stored(4);

  static TableDefinition TwoColumns() {
    TableDefinition table;
    table.columns = {MakeColumn(kColumn, "a"), MakeColumn(kDropped, "b")};
    return table;
  }

  const Object& Table() const { return *_base->Find(kTable); }

  Operations WithHeader(auto&& change) const {
    auto table = std::make_shared<Object>(Table());
    change(table->header);
    return {Put{std::move(table)}};
  }

  Operations WithDefinition(auto&& change) const {
    auto table = std::make_shared<Object>(Table());
    auto definition = table->As<TableDefinition>();
    change(definition);
    table->definition =
      std::make_shared<const TableDefinition>(std::move(definition));
    return {Put{std::move(table)}};
  }

  void ExpectConcurrent(const Operations& first, const Operations& second,
                        std::string_view name) const {
    const auto newest = _base->With(first);
    try {
      static_cast<void>(newest->With(second, *_base));
      FAIL();
    } catch (const irs::SqlException& error) {
      EXPECT_EQ(error.error().errcode, ERRCODE_T_R_SERIALIZATION_FAILURE);
      EXPECT_EQ(error.message(),
                absl::StrCat("could not serialize access due to concurrent "
                             "update of \"",
                             name, "\""));
    }
  }

  const VersionPtr _base = VersionOf({
    Make<SchemaDefinition>(kSchema, 0, "public"),
    Make(kTable, kSchema, "t", TwoColumns()),
  });
};

TEST_F(ConcurrentVersionTest, HeaderAndDefinitionOfTwoCommitsMeet) {
  const auto rename = WithHeader([](Header& header) {
    header.name = "renamed";
    header.parts = {{.oid = kColumn, .comment = "kept"},
                    {.oid = kDropped, .comment = "goes with its column"}};
  });
  const auto alter =
    WithDefinition([](TableDefinition& table) { table.columns.pop_back(); });
  for (const auto& [first, second] :
       {std::pair{&rename, &alter}, std::pair{&alter, &rename}}) {
    const auto version = _base->With(*first)->With(*second, *_base);
    const auto& table = *version->Find(kTable);
    EXPECT_EQ(table.header.name, "renamed");
    EXPECT_EQ(table.As<TableDefinition>().columns.size(), 1);
    ASSERT_EQ(table.header.parts.size(), 1);
    EXPECT_EQ(table.header.parts.front().oid, kColumn);
    EXPECT_EQ(version->Find(NameView{kSchema, NameSet::Relations, "renamed"}),
              kTable);
    EXPECT_EQ(version->Find(NameView{kSchema, NameSet::Relations, "t"}), 0);
  }
}

TEST_F(ConcurrentVersionTest, ACommentGoesWithTheCheckThatAnotherCommitDrops) {
  constexpr auto kDomain = Stored(30);
  constexpr auto kCheck = Stored(31);
  TypeDefinition positive;
  positive.type = duckdb::LogicalType::INTEGER;
  positive.domain.emplace().checks = {{.oid = kCheck, .name = "is_positive"}};
  const auto base = _base->With(
    Operations{Put{Make(kDomain, kSchema, "positive", std::move(positive))}});
  auto commented = std::make_shared<Object>(*base->Find(kDomain));
  commented->header.parts = {{.oid = kCheck, .comment = "why"}};
  auto unchecked = std::make_shared<Object>(*base->Find(kDomain));
  auto definition = unchecked->As<TypeDefinition>();
  definition.domain->checks.clear();
  unchecked->definition =
    std::make_shared<const TypeDefinition>(std::move(definition));
  const auto version = base->With(Operations{Put{std::move(unchecked)}})
                         ->With(Operations{Put{std::move(commented)}}, *base);
  EXPECT_TRUE(version->Find(kDomain)->header.parts.empty());
}

TEST_F(ConcurrentVersionTest, TheSameHalfOrObjectIsRefused) {
  const auto rename = [&](std::string name) {
    return WithHeader([&](Header& header) { header.name = std::move(name); });
  };
  const auto alter =
    WithDefinition([](TableDefinition& table) { table.columns.pop_back(); });
  ExpectConcurrent(rename("x"), rename("y"), "t");
  ExpectConcurrent(alter, WithDefinition([](TableDefinition& table) {
                     table.columns.front().name = "c";
                   }),
                   "t");
  ExpectConcurrent({Drop{kTable}}, alter, "t");
  ExpectConcurrent(alter, {Drop{kTable}}, "t");
}

TEST_F(ConcurrentVersionTest, ANameThatIsTakenMeanwhileIsRefused) {
  const Operations first{
    Put{Make<SequenceDefinition>(Stored(20), kSchema, "s")}};
  const Operations second{Put{Make(Stored(21), kSchema, "s", TwoColumns())}};
  ExpectConcurrent(first, second, "s");
}

TEST_F(ConcurrentVersionTest, TwoNamesAreSwappedInOneCommit) {
  const auto version = VersionOf({
    Make<SchemaDefinition>(kSchema, 0, "public"),
    Make<SequenceDefinition>(Stored(20), kSchema, "a"),
    Make<SequenceDefinition>(Stored(21), kSchema, "b"),
  });
  const auto swapped = version->With(Operations{
    Put{Make<SequenceDefinition>(Stored(20), kSchema, "b")},
    Put{Make<SequenceDefinition>(Stored(21), kSchema, "a")},
  });
  EXPECT_EQ(swapped->Find(NameView{kSchema, NameSet::Relations, "a"}),
            Stored(21));
  EXPECT_EQ(swapped->Find(NameView{kSchema, NameSet::Relations, "b"}),
            Stored(20));
}

TEST(CatalogVersionTest, AnObjectIsListedInOneSetOfNames) {
  constexpr auto kSchema = Stored(1);
  constexpr auto kPair = Stored(2);
  constexpr auto kTable = Stored(3);
  TypeDefinition pair;
  pair.type =
    duckdb::LogicalType::STRUCT({{"a", duckdb::LogicalType::INTEGER}});
  TableDefinition table;
  table.row_type = Stored(4);
  const auto version = VersionOf({
    Make<SchemaDefinition>(kSchema, 0, "public"),
    Make(kPair, kSchema, "pair", std::move(pair)),
    Make(kTable, kSchema, "t", std::move(table)),
  });
  const auto listed = [&](NameSet set) {
    std::vector<Oid> oids;
    version->ForEachIn(kSchema, set,
                       [&](std::string_view, const ObjectPtr& object) {
                         oids.push_back(object->header.oid);
                       });
    return oids;
  };
  EXPECT_EQ(listed(NameSet::Types), std::vector{kPair});
  EXPECT_EQ(listed(NameSet::Relations), std::vector{kTable});
  EXPECT_EQ(version->Find(NameView{kSchema, NameSet::Relations, "pair"}),
            kPair);
}

TEST(OwnerTest, WhatBelongsToATableHasTheOwnerOfTheTable) {
  constexpr auto kSchema = Stored(1);
  constexpr auto kTable = Stored(2);
  constexpr auto kIndex = Stored(3);
  constexpr auto kAlice = Stored(20);
  constexpr auto kBob = Stored(21);
  SequenceDefinition of_column;
  of_column.table = kTable;
  JobDefinition refresh;
  refresh.work = kIndex;
  JobDefinition script;
  script.work = "SELECT 1";
  const auto version = VersionOf({
    Make<SchemaDefinition>(kSchema, 0, "public", {}, kBob),
    Make<TableDefinition>(kTable, kSchema, "t", {}, kAlice),
    Make<IndexDefinition>(kIndex, kTable, "i", {}, 0),
    Make(Stored(4), kTable, "tr", TriggerDefinition{}, 0),
    Make(Stored(5), kSchema, "s", of_column, 0),
    Make(Stored(6), kSchema, "refresh", refresh, 0),
    Make(Stored(7), kSchema, "script", script, kBob),
    Make<SequenceDefinition>(Stored(8), kSchema, "own", {}, kBob),
  });
  const auto owner = [&](uint32_t number) {
    return version->OwnerOf(*version->Find(Stored(number)));
  };
  EXPECT_EQ(owner(2), kAlice);
  EXPECT_EQ(owner(3), kAlice);
  EXPECT_EQ(owner(4), kAlice);
  EXPECT_EQ(owner(5), kAlice);
  EXPECT_EQ(owner(6), kAlice);
  EXPECT_EQ(owner(7), kBob);
  EXPECT_EQ(owner(8), kBob);
}

TEST(CatalogViewTest, OperationsGoToTheirVersion) {
  constexpr auto kSchema = Stored(1);
  constexpr auto kTemporary = OfSession(1);
  const CatalogView before{
    VersionOf({Make<SchemaDefinition>(kSchema, 0, "public")}),
    VersionOf({}),
    VersionOf({}),
  };
  const auto after = before.With(Operations{
    Put{Make<SchemaDefinition>(kTemporary, 0, "pg_temp")},
    Put{Make<SequenceDefinition>(Stored(2), kSchema, "s")},
  });
  EXPECT_EQ(after.TemporarySchema(), kTemporary);
  EXPECT_EQ(after.Get(Stored(2)).header.name, "s");
  EXPECT_EQ(&after.Newest(), &before.Newest());
  EXPECT_FALSE(before.Find(Stored(2)));

  const auto dropped = after.With(Operations{Drop{kTemporary}});
  EXPECT_EQ(dropped.TemporarySchema(), 0);
  EXPECT_EQ(&dropped.Stored(), &after.Stored());
}

}  // namespace
}  // namespace sdb::catalog
