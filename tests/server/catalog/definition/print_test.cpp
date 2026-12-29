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

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/index/features.hpp"
#include "iresearch/types/interval.hpp"
#include "server/catalog/definition/current_names.hpp"
#include "server/catalog/definition/place_script.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/catalog/search_path.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/query_node/insert.hpp"
#include "server/parser/statement/select.hpp"
#include "tests/server/catalog/objects.hpp"

namespace sdb::catalog {
namespace {

using duckdb::LogicalType;
using test::Call;
using test::ColumnRef;
using test::Listed;
using test::Make;
using test::MakeColumn;
using test::MakeObject;
using test::OfSession;
using test::Select;
using test::Stored;
using test::TableOf;

constexpr auto kShop = Stored(1);
constexpr auto kPublicSchemaOid = Stored(2);
constexpr auto kSales = Stored(3);
constexpr auto kOrders = Stored(10);
constexpr auto kId = Stored(11);
constexpr auto kNote = Stored(12);
constexpr auto kMood = Stored(20);
constexpr auto kRate = Stored(21);
constexpr auto kWords = Stored(22);

LogicalType Mood() {
  return LogicalType{LogicalType::VARCHAR}.WithOid(kMood, "mood");
}

TableDefinition Orders(std::string id = "id") {
  TableDefinition table;
  table.columns = {MakeColumn(kId, std::move(id), LogicalType::BIGINT),
                   MakeColumn(kNote, "note", Mood())};
  table.constraints = {
    {
      .oid = Stored(13),
      .type = Constraint::Type::NotNull,
      .name = "orders_id_not_null",
      .columns = {kId},
    },
    {
      .oid = Stored(14),
      .index = Stored(15),
      .type = Constraint::Type::Primary,
      .name = "orders_pkey",
      .columns = {kId},
    },
  };
  return table;
}

FunctionDefinition Rate() {
  FunctionDefinition function;
  function.parameters = {{.name = "x", .type = LogicalType::BIGINT}};
  function.result = {{.type = LogicalType::VARCHAR}};
  function.body = "SELECT x";
  return function;
}

std::vector<Oid> NothingUsed(const Object&) { return {}; }

std::vector<ObjectPtr> Objects() {
  TypeDefinition mood;
  mood.type = Mood();
  return {
    Make<DatabaseDefinition>(kShop, 0, "shop"),
    Make<SchemaDefinition>(kPublicSchemaOid, kShop, "public"),
    Make<SchemaDefinition>(kSales, kShop, "Sales"),
    Make(kOrders, kPublicSchemaOid, "orders", Orders()),
    Make(kMood, kPublicSchemaOid, "mood", std::move(mood)),
    Make(kRate, kPublicSchemaOid, "rate", Rate()),
    Make<DictionaryDefinition>(kWords, kSales, "words"),
  };
}

class PrintTest : public ::testing::Test {
 protected:
  void Put(ObjectPtr object) {
    _stored = _stored->With(Operations{catalog::Put{std::move(object)}});
  }

  CatalogView View() const { return {_stored, _session, _stored}; }

  std::string Create(const ObjectPtr& object, Script part = Script::Whole) {
    Put(object);
    const auto view = View();
    return Printer{view, kShop}.Create(*object, part);
  }

  std::string QueryOf(const ObjectPtr& view_object) const {
    const auto view = View();
    return Printer{view, kShop}.ViewQuery(*view_object);
  }

  static duckdb::SeenColumn SeenId() { return {.name = "id", .column = kId}; }

  static ObjectPtr ViewOver(
    std::vector<std::unique_ptr<duckdb::ParsedExpression>> outputs,
    std::unique_ptr<duckdb::TableRef> from) {
    ViewDefinition view;
    view.query = Select(std::move(outputs), std::move(from));
    return Make(Stored(500), kPublicSchemaOid, "v", std::move(view));
  }

  std::unique_ptr<duckdb::BaseTableRef> FromOrders() const {
    return TableOf(*_stored->Find(kOrders), "public", {SeenId()});
  }

  VersionPtr _stored = test::VersionOf(Objects());
  VersionPtr _session = test::VersionOf({
    Make<SchemaDefinition>(OfSession(1), 0, "pg_temp"),
    Make<TableDefinition>(OfSession(2), OfSession(1), "Mine"),
  });
};

TEST_F(PrintTest, NamesShowThePlaceWhenItIsNotHome) {
  const auto view = View();
  const auto name = [&](Oid home, Oid oid) {
    return Printer{view, home}.Name(view.Get(oid));
  };
  EXPECT_EQ(name(kShop, kOrders), "public.orders");
  EXPECT_EQ(name(0, kOrders), "shop.public.orders");
  EXPECT_EQ(name(kShop, kWords), "\"Sales\".words");
  EXPECT_EQ(name(kShop, kSales), "\"Sales\"");
  EXPECT_EQ(name(0, kSales), "shop.\"Sales\"");
  EXPECT_EQ(name(kShop, kShop), "shop");
  EXPECT_EQ(name(kShop, OfSession(2)), "pg_temp.\"Mine\"");
  EXPECT_EQ(name(OfSession(1), OfSession(2)), "\"Mine\"");
  const Printer printer{view, kShop};
  EXPECT_EQ(printer.NameOf(view.Get(kOrders), Stored(15)).ToString(),
            "public.orders_pkey");
  EXPECT_EQ(printer.Signature(view.Get(kRate)), "public.rate(bigint)");
  EXPECT_EQ(printer.Type(LogicalType::LIST(Mood())), "public.mood[]");
  EXPECT_EQ(printer.SqlType(LogicalType::LIST(LogicalType::VARCHAR)), "text[]");
}

TEST_F(PrintTest, ATableWithEverything) {
  auto table = Orders();
  auto& id = table.columns[0];
  id.content = Column::Content::Default;
  id.value = duckdb::ConstantExpression::Integer(7);
  table.columns[1].compression = duckdb::CompressionType::COMPRESSION_ZSTD;
  table.columns[1].compression_level = 3;
  auto twice = MakeColumn(Stored(30), "twice");
  twice.content = Column::Content::Stored;
  twice.value = Call("rate", kRate, Listed(ColumnRef({"id"}, kId)));
  table.columns.push_back(std::move(twice));
  table.constraints.push_back({
    .oid = Stored(31),
    .type = Constraint::Type::NotNull,
    .name = "note_is_there",
    .columns = {kNote},
  });
  table.constraints.push_back({
    .oid = Stored(32),
    .index = Stored(33),
    .type = Constraint::Type::Unique,
    .name = "orders_id_note_key",
    .columns = {kId, kNote},
  });
  table.constraints.push_back({
    .oid = Stored(34),
    .referenced_table = kOrders,
    .referenced_key = Stored(14),
    .type = Constraint::Type::Foreign,
    .name = "again",
    .columns = {Stored(30)},
    .referenced_columns = {kId},
  });
  table.constraints.push_back({
    .oid = Stored(35),
    .type = Constraint::Type::Check,
    .validated = false,
    .name = "orders_id_check",
    .check = Call("rate", kRate, Listed(ColumnRef({"id"}, kId))),
  });
  table.sort = {{.expression = ColumnRef({"id"}, kId)}};
  table.options = {{"compaction_interval", duckdb::Value::INTEGER(0)}};
  const auto object =
    Make(kOrders, kPublicSchemaOid, "orders", std::move(table));
  const std::string before =
    "CREATE TABLE public.orders(id BIGINT DEFAULT(7) PRIMARY KEY, note "
    "public.mood USING COMPRESSION ZSTD(compression_level = 3) CONSTRAINT "
    "note_is_there NOT NULL, twice INTEGER GENERATED ALWAYS "
    "AS(public.rate(id)) STORED, UNIQUE(id, note)";
  const std::string after =
    ") SORTED BY (id ASC NULLS LAST) WITH (compaction_interval = 0)";
  const std::string foreign =
    "CONSTRAINT again FOREIGN KEY (twice) REFERENCES public.orders(id)";
  const std::string check = "ADD CHECK (public.rate(id)) NOT VALID";
  EXPECT_EQ(Create(object), before + ", " + foreign + after +
                              ";\nALTER TABLE public.orders " + check);
  EXPECT_EQ(Create(object, Script::BeforeRows), before + after);
  const auto view = View();
  const Printer printer{view, kShop};
  EXPECT_EQ(printer.AfterRows(*object),
            "ALTER TABLE public.orders ADD " + foreign + ", " + check + ";\n");
  EXPECT_EQ(printer.ConstraintDefinition(*object, Stored(31)), "NOT NULL note");
  EXPECT_EQ(printer.ConstraintDefinition(*object, Stored(14)),
            "PRIMARY KEY (id)");
  const auto& key = object->As<TableDefinition>().constraints[1];
  EXPECT_EQ(printer.ConstraintOf(*object, key), "PRIMARY KEY(id)");
  EXPECT_EQ(printer.KeyIndex(*object, key),
            "CREATE UNIQUE INDEX orders_pkey ON public.orders USING inverted "
            "(id)");
}

TEST_F(PrintTest, AKeyKeepsHowItsCheckModeWasWritten) {
  auto table = Orders();
  auto& key = table.constraints[1];
  key.check_mode = duckdb::ConstraintCheckMode::IMMEDIATE;
  table.constraints.push_back({
    .oid = Stored(32),
    .index = Stored(33),
    .type = Constraint::Type::Unique,
    .check_mode = duckdb::ConstraintCheckMode::DEFERRED,
    .name = "orders_id_note_key",
    .columns = {kId, kNote},
  });
  EXPECT_EQ(Create(Make(kOrders, kPublicSchemaOid, "orders", std::move(table))),
            "CREATE TABLE public.orders(id BIGINT PRIMARY KEY IMMEDIATE, note "
            "public.mood, UNIQUE(id, note) DEFERRED)");
}

TEST_F(PrintTest, TemporaryObjects) {
  const auto view = View();
  const auto& mine = view.Get(OfSession(2));
  EXPECT_EQ((Printer{view, kShop}.Create(mine)),
            "CREATE TEMPORARY TABLE pg_temp.\"Mine\"()");
  EXPECT_EQ((Printer{view, OfSession(1)}.Create(mine)),
            "CREATE TABLE \"Mine\"()");
}

TEST_F(PrintTest, SequencesTypesAndSchemas) {
  SequenceDefinition sequence;
  sequence.type = LogicalType::BIGINT;
  sequence.max = 100;
  sequence.table = kOrders;
  sequence.column = kId;
  const auto numbers =
    Make(Stored(40), kPublicSchemaOid, "numbers", std::move(sequence));
  EXPECT_EQ(Create(numbers),
            "CREATE SEQUENCE public.numbers INCREMENT BY 1 MINVALUE 1 MAXVALUE "
            "100 START 1 NO CYCLE OWNED BY public.orders.id");
  EXPECT_EQ(Create(numbers, Script::BeforeRows),
            "CREATE SEQUENCE public.numbers INCREMENT BY 1 MINVALUE 1 MAXVALUE "
            "100 START 1 NO CYCLE");
  const auto view = View();
  EXPECT_EQ((Printer{view, kShop}.AfterRows(*numbers)),
            "ALTER SEQUENCE public.numbers OWNED BY public.orders.id;\n");

  TypeDefinition pair;
  pair.type = LogicalType::STRUCT({{"a", Mood()}, {"b", LogicalType::DATE}});
  EXPECT_EQ(Create(Make(Stored(41), kPublicSchemaOid, "pair", std::move(pair))),
            "CREATE TYPE public.pair AS STRUCT(a public.mood, b DATE)");

  TypeDefinition positive;
  positive.type = LogicalType::INTEGER;
  positive.domain.emplace();
  positive.domain->not_null = true;
  positive.domain->default_value = duckdb::ConstantExpression::Integer(1);
  const auto rated = [](Oid oid, std::string name, bool validated) {
    return DomainCheck{
      .oid = oid,
      .validated = validated,
      .name = std::move(name),
      .expression = Call("rate", kRate, Listed(ColumnRef({"value"}))),
    };
  };
  positive.domain->checks = {rated(Stored(43), "is_rated", true),
                             rated(Stored(45), "later", false)};
  EXPECT_EQ(
    Create(Make(Stored(42), kPublicSchemaOid, "positive", std::move(positive))),
    "CREATE DOMAIN public.positive AS INTEGER DEFAULT 1 NOT NULL CONSTRAINT "
    "is_rated CHECK(public.rate(VALUE));\nALTER DOMAIN public.positive ADD "
    "CONSTRAINT later CHECK (public.rate(VALUE)) NOT VALID");
  EXPECT_EQ(Create(Make<SchemaDefinition>(Stored(44), kShop, "extra")),
            "CREATE SCHEMA extra");
}

TEST_F(PrintTest, ADomainSaysThatItDoesNotTakeTheDefaultOfItsBase) {
  const auto domain = [](LogicalType type, bool has_default) {
    TypeDefinition domain;
    domain.type = std::move(type);
    domain.domain.emplace();
    if (has_default) {
      domain.domain->default_value = duckdb::ConstantExpression::Integer(1);
    }
    return domain;
  };
  const auto over = [](Oid oid, std::string name) {
    return LogicalType{LogicalType::INTEGER}.Derive(oid, std::move(name), 0,
                                                    true);
  };
  Put(Make(Stored(40), kPublicSchemaOid, "one",
           domain(LogicalType::INTEGER, true)));
  Put(Make(Stored(41), kPublicSchemaOid, "plain",
           domain(LogicalType::INTEGER, false)));
  EXPECT_EQ(Create(Make(Stored(42), kPublicSchemaOid, "a",
                        domain(over(Stored(40), "one"), false))),
            "CREATE DOMAIN public.a AS public.one DEFAULT NULL");
  EXPECT_EQ(Create(Make(Stored(43), kPublicSchemaOid, "b",
                        domain(over(Stored(40), "one"), true))),
            "CREATE DOMAIN public.b AS public.one DEFAULT 1");
  EXPECT_EQ(Create(Make(Stored(44), kPublicSchemaOid, "c",
                        domain(over(Stored(41), "plain"), false))),
            "CREATE DOMAIN public.c AS public.plain");
}

TEST_F(PrintTest, FunctionsAndMacros) {
  auto function = Rate();
  function.volatility = FunctionDefinition::Volatility::Immutable;
  function.strict = true;
  function.security_definer = true;
  function.search_path = "\"$user\", public, lake.sales";
  function.body = "SELECT '$function$'";
  EXPECT_EQ(Create(Make(Stored(50), kPublicSchemaOid, "f", function)),
            "CREATE OR REPLACE FUNCTION public.f(x bigint)\n RETURNS text\n "
            "LANGUAGE sql\n IMMUTABLE STRICT SECURITY DEFINER\n SET "
            "search_path TO '$user', 'public', lake.sales\nAS "
            "$functionx$SELECT '$function$'$functionx$");

  FunctionDefinition procedure;
  procedure.type = FunctionDefinition::Type::Procedure;
  procedure.parameters = {
    {.name = "x", .type = Mood()},
    {
      .name = "y",
      .type = LogicalType::INTEGER,
      .default_value = duckdb::ConstantExpression::Integer(3),
      .mode = Parameter::Mode::InOut,
    },
  };
  procedure.body = "SELECT 1";
  EXPECT_EQ(Create(Make(Stored(51), kPublicSchemaOid, "p", procedure)),
            "CREATE OR REPLACE PROCEDURE public.p(IN x public.mood, INOUT y "
            "integer DEFAULT 3)\n LANGUAGE sql\nAS $procedure$SELECT "
            "1$procedure$");

  FunctionDefinition table = Rate();
  table.returns_set = true;
  table.result = {{.name = "i", .type = LogicalType::INTEGER},
                  {.name = "s", .type = LogicalType::VARCHAR}};
  const auto rows = Make(Stored(52), kPublicSchemaOid, "rows", table);
  const auto view = View();
  const Printer printer{view, kShop};
  EXPECT_EQ(printer.Result(*rows), "TABLE(i integer, s text)");
  EXPECT_EQ(printer.Arguments(*rows, true), "x bigint");
  table.parameters.push_back({.name = "i", .mode = Parameter::Mode::Out});
  EXPECT_EQ(printer.Result(*Make(Stored(54), kPublicSchemaOid, "outs", table)),
            "SETOF record");

  FunctionDefinition macro;
  macro.type = FunctionDefinition::Type::ScalarMacro;
  macro.parameters = {
    {.name = "a"},
    {.name = "b", .default_value = duckdb::ConstantExpression::Integer(3)},
  };
  macro.body = "Rate( a ) + b";
  EXPECT_EQ(Create(Make(Stored(53), kPublicSchemaOid, "m", macro)),
            "CREATE MACRO public.m (a, b := 3) AS Rate( a ) + b");
  macro.type = FunctionDefinition::Type::TableMacro;
  macro.body = "FROM range(a)";
  EXPECT_EQ(Create(Make(Stored(55), kPublicSchemaOid, "t", std::move(macro))),
            "CREATE MACRO public.t (a, b := 3) AS TABLE FROM range(a)");
}

TEST_F(PrintTest, IndexesFollowTheirRelation) {
  IndexDefinition index;
  index.unique = true;
  index.keys = {
    {.column = kNote, .dictionary = kWords},
    {.expression = Call("rate", kRate, Listed(ColumnRef({"orders", "id"})))},
    {
      .column = kNote,
      .method = "hnsw",
      .options = {{"m", duckdb::Value::INTEGER(32)},
                  {"metric", duckdb::Value{"cosine"}}},
    },
    {.column = kId, .method = "plain"},
  };
  index.included = {
    {.column = kId},
    {.column = kNote, .distinct = irs::DistinctStats::Exact},
  };
  index.seen.name = "orders";
  index.seen.columns = {SeenId()};
  index.options = {{"row_group_size", duckdb::Value::INTEGER(5)}};
  Put(Make(kOrders, kSales, "invoices", Orders("number")));
  EXPECT_EQ(Create(Make(Stored(60), kOrders, "search", std::move(index))),
            "CREATE UNIQUE INDEX search ON \"Sales\".invoices USING inverted "
            "(note \"Sales\".words, public.rate(number), note hnsw (m = 32, "
            "metric = 'cosine'), number plain ()) INCLUDE (number, note "
            "included (distinct = 'exact')) WITH (row_group_size = 5)");
}

TEST_F(PrintTest, AnIndexOverAViewSaysHowOftenItIsRefreshed) {
  constexpr auto kFiles = Stored(500);
  constexpr auto kSearch = Stored(60);
  constexpr auto kPath = Stored(503);
  ViewDefinition files;
  files.query = Select(Listed(ColumnRef({"id"})), FromOrders());
  files.columns = {{.oid = kPath, .name = "id"}};
  Put(Make(kFiles, kPublicSchemaOid, "files", std::move(files)));
  IndexDefinition index;
  index.keys = {{.column = kPath}};
  const auto search = Make(kSearch, kFiles, "search", std::move(index));
  const std::string text =
    "CREATE INDEX search ON public.files USING inverted (id) WITH "
    "(reindex_interval = ";
  EXPECT_EQ(Create(search), text + "0)");

  JobDefinition refresh;
  refresh.schedule.interval = {0, 0, 30 * duckdb::Interval::MICROS_PER_MINUTE};
  refresh.work = kSearch;
  const auto job = Make(Stored(61), kPublicSchemaOid, "search", refresh, 0);
  EXPECT_EQ(Create(job),
            "ALTER JOB public.search SET SCHEDULE EVERY INTERVAL '00:30:00'");
  EXPECT_EQ(Create(search), text + "1800000)");
  refresh.schedule.interval = {1, 0, 0};
  refresh.schedule.kind = duckdb::JobScheduleKind::AFTER;
  refresh.suspended = true;
  EXPECT_EQ(Create(Make(Stored(61), kPublicSchemaOid, "monthly", refresh, 0)),
            "ALTER JOB public.search RENAME TO monthly;\n"
            "ALTER JOB public.monthly SET SCHEDULE AFTER INTERVAL '1 mon';\n"
            "ALTER JOB public.monthly SUSPEND");
  EXPECT_EQ(Create(search), text + "2592000000)");
}

TEST_F(PrintTest, AScriptFillsAnIndexOverAViewFromTheRows) {
  constexpr auto kFiles = Stored(500);
  constexpr auto kSearch = Stored(501);
  constexpr auto kFound = Stored(502);
  constexpr auto kPath = Stored(503);
  const auto reads = [](Oid column, std::unique_ptr<duckdb::TableRef> from) {
    ViewDefinition view;
    view.query = Select(Listed(ColumnRef({"id"}, column)), std::move(from));
    view.columns = {{.oid = column + 10, .name = "id"}};
    return view;
  };
  auto files = reads(kId, FromOrders());
  files.columns.front().oid = kPath;
  Put(Make(kFiles, kPublicSchemaOid, "files", std::move(files)));
  IndexDefinition index;
  index.keys = {{.column = kPath}};
  const auto search = Make(kSearch, kFiles, "search", std::move(index), 0);
  Put(search);
  Put(Make(kFound, kPublicSchemaOid, "found",
           reads(kPath, TableOf(*search, "public",
                                {{.name = "id", .column = kPath}}))));
  const auto view = View();
  const auto script = ScriptOf(
    {view, kShop}, ParseSearchPath("sales, public"), kShop,
    [](const Object& object) { return object.header.oid >= kFiles; },
    NothingUsed);
  EXPECT_EQ(script.set_path, "SET search_path TO 'sales', 'public';\n");
  EXPECT_EQ(script.settings,
            "SET check_function_bodies = false;\n"
            "SET integer_division = false;\n");
  EXPECT_EQ(script.before_rows,
            "CREATE VIEW public.files AS SELECT id FROM public.orders;\n");
  EXPECT_EQ(script.after_rows,
            "CREATE INDEX search ON public.files USING inverted (id) WITH "
            "(reindex_interval = 0);\n"
            "CREATE VIEW public.found AS SELECT id FROM public.search;\n");
}

TEST_F(PrintTest, TextsComeFirstAndWhatMayCallThemLast) {
  Put(ViewOver(Listed(ColumnRef({"id"})), FromOrders()));
  TableDefinition later;
  later.columns = {MakeColumn(Stored(502), "x")};
  Put(Make(Stored(501), kPublicSchemaOid, "later", std::move(later)));
  FunctionDefinition macro;
  macro.type = FunctionDefinition::Type::ScalarMacro;
  macro.body = "1 + 1";
  Put(Make(Stored(503), kPublicSchemaOid, "two", std::move(macro)));
  const auto view = View();
  const auto script = ScriptOf(
    {view, kShop}, {}, kShop,
    [](const Object& object) { return object.header.oid >= Stored(500); },
    NothingUsed);
  EXPECT_EQ(script.before_rows,
            "CREATE MACRO public.two () AS 1 + 1;\n"
            "CREATE TABLE public.later(x INTEGER);\n"
            "CREATE VIEW public.v AS SELECT id FROM public.orders;\n");
}

TEST_F(PrintTest, WhatATextUsesComesBeforeItsCallers) {
  constexpr auto kText = Stored(500);
  constexpr auto kPart = Stored(503);
  FunctionDefinition text;
  text.type = FunctionDefinition::Type::ScalarMacro;
  text.body = "part() + 1";
  Put(Make(kText, kPublicSchemaOid, "total", std::move(text)));
  TableDefinition caller;
  caller.columns = {MakeColumn(Stored(502), "x")};
  caller.columns.front().content = Column::Content::Default;
  caller.columns.front().value = Call("total", kText, {});
  Put(Make(Stored(501), kPublicSchemaOid, "caller", std::move(caller)));
  FunctionDefinition part;
  part.result = {{.type = LogicalType::INTEGER}};
  part.body = duckdb::ConstantExpression::Integer(1);
  Put(Make(kPart, kPublicSchemaOid, "part", std::move(part)));
  const auto view = View();
  const auto script = ScriptOf(
    {view, kShop}, {}, kShop,
    [](const Object& object) { return object.header.oid >= kText; },
    [&](const Object& function) {
      EXPECT_EQ(function.header.oid, kText);
      return std::vector{kPart};
    });
  EXPECT_EQ(script.before_rows,
            "CREATE MACRO public.total () AS part() + 1;\n"
            "CREATE OR REPLACE FUNCTION public.part()\n"
            " RETURNS integer\n"
            " LANGUAGE sql\n"
            "RETURN 1;\n"
            "CREATE TABLE public.caller(x INTEGER DEFAULT(public.total()));\n");
}

TEST_F(PrintTest, ASubscriptionComesWithoutItsPassword) {
  SubscriptionDefinition subscription;
  subscription.connection =
    "host=a password='it\\'s' dbname='my db' sslpassword=x";
  subscription.publications = {"orders", "Others"};
  subscription.slot = "feed";
  EXPECT_EQ(Create(Make(Stored(62), kShop, "feed", subscription)),
            "CREATE SUBSCRIPTION feed CONNECTION 'dbname=''my db'' host=a' "
            "PUBLICATION orders, \"Others\" WITH (connect = false, slot_name = "
            "'feed')");
  subscription.connection = "postgres://a/shop";
  EXPECT_EQ(Create(Make(Stored(62), kShop, "feed", std::move(subscription))),
            "CREATE SUBSCRIPTION feed CONNECTION 'postgres://a/shop' "
            "PUBLICATION orders, \"Others\" WITH (connect = false, slot_name = "
            "'feed')");
}

TEST_F(PrintTest, AnInsertIntoARenamedTableKeepsItsName) {
  const auto text = [&](std::vector<duckdb::Identifier> returned) {
    auto insert = std::make_unique<duckdb::InsertQueryNode>();
    insert->qualified_name = {"public", "orders"};
    insert->reference.oid = kOrders;
    insert->seen.schema = "public";
    insert->seen.name = "orders";
    insert->seen.columns = {SeenId()};
    insert->columns = {"id"};
    insert->select_statement = std::make_unique<duckdb::SelectStatement>();
    insert->select_statement->node =
      Select(Listed(duckdb::ConstantExpression::Integer(1)), nullptr)->Copy();
    insert->returning_list = Listed(ColumnRef(std::move(returned), kId));
    const auto view = View();
    return Printer{view, kShop}.Query(*insert);
  };
  Put(Make(kOrders, kSales, "invoices", Orders("number")));
  EXPECT_EQ(text({"id"}),
            "INSERT INTO \"Sales\".invoices (number) SELECT 1 RETURNING number "
            "AS id");
  EXPECT_EQ(text({"orders", "id"}),
            "INSERT INTO \"Sales\".invoices AS orders (number) SELECT 1 "
            "RETURNING orders.number AS id");
}

TEST_F(PrintTest, ADictionaryIsAChainOfStages) {
  const auto pipe = [](std::unique_ptr<duckdb::ParsedExpression> left,
                       std::unique_ptr<duckdb::ParsedExpression> right) {
    auto call = Call("|", 0, Listed(std::move(left), std::move(right)));
    call->IsOperatorMutable() = true;
    return call;
  };
  DictionaryDefinition dictionary;
  dictionary.stages = pipe(pipe(Call("a", 0, {}), Call("b", 0, {})),
                           pipe(Call("c", 0, {}), Call("d", 0, {})));
  dictionary.features =
    std::to_underlying(irs::IndexFeatures::Freq | irs::IndexFeatures::Pos);
  EXPECT_EQ(Create(Make(Stored(62), kSales, "chain", std::move(dictionary))),
            "CREATE TEXT SEARCH DICTIONARY \"Sales\".chain AS a() | b() | "
            "(c() | d()) WITH (frequency, position)");

  auto split = Call("split_text", 0, {});
  split->GetArgumentsMutable().emplace_back(
    duckdb::Identifier{"case"}, duckdb::ConstantExpression::String("lower"));
  split->GetArgumentsMutable().emplace_back(
    duckdb::Identifier{"Other"}, duckdb::ConstantExpression::Integer(1));
  DictionaryDefinition named;
  named.stages = std::move(split);
  EXPECT_EQ(Create(Make(Stored(63), kSales, "named", std::move(named))),
            "CREATE TEXT SEARCH DICTIONARY \"Sales\".named AS "
            "split_text(case := 'lower', \"Other\" := 1)");
}

TEST_F(PrintTest, RolesAndTheirRights) {
  constexpr auto kAlice = Stored(80);
  constexpr auto kBob = Stored(81);
  Put(Make<RoleDefinition>(kAlice, 0, "alice"));
  Put(Make<RoleDefinition>(kBob, 0, "Bob"));
  EXPECT_EQ(
    Create(Make<MembershipDefinition>(
      Stored(82), 0, "", {.role = kAlice, .member = kBob, .grantor = kAlice})),
    "GRANT alice TO \"Bob\" WITH ADMIN FALSE, INHERIT TRUE, SET TRUE "
    "GRANTED BY alice");
  EXPECT_EQ(Create(Make<SettingDefinition>(
              Stored(83), 0, "",
              {
                .database = kShop,
                .role = kAlice,
                .values = {{"search_path", "a, \"b c\""}, {"threads", "4"}},
              })),
            "ALTER ROLE alice IN DATABASE shop SET search_path TO 'a', 'b c';\n"
            "ALTER ROLE alice IN DATABASE shop SET threads TO '4'");
  EXPECT_EQ(
    Create(Make<SettingDefinition>(
      Stored(84), 0, "", {.database = kShop, .values = {{"search_path", ""}}})),
    "ALTER DATABASE shop SET search_path TO ''");
  auto defaults = MakeObject<DefaultPrivilegesDefinition>(
    Stored(85), 0, "",
    {.role = kAlice, .schema = kSales, .objects = Kind::Table});
  defaults.header.grants_given = true;
  defaults.header.grants = {
    {.role = kPublic, .rights = AclMode::Select},
    {
      .role = kBob,
      .rights = AclMode::Select | AclMode::Insert,
      .options = AclMode::Insert,
    },
  };
  EXPECT_EQ(
    Create(std::make_shared<const Object>(std::move(defaults))),
    "ALTER DEFAULT PRIVILEGES FOR ROLE alice IN SCHEMA \"Sales\" GRANT SELECT "
    "ON TABLES TO PUBLIC;\n"
    "ALTER DEFAULT PRIVILEGES FOR ROLE alice IN SCHEMA \"Sales\" GRANT SELECT "
    "ON TABLES TO \"Bob\";\n"
    "ALTER DEFAULT PRIVILEGES FOR ROLE alice IN SCHEMA \"Sales\" GRANT INSERT "
    "ON TABLES TO \"Bob\" WITH GRANT OPTION");
}

TEST_F(PrintTest, ATriggerNamesTheColumnsOfToday) {
  TriggerDefinition trigger;
  trigger.events = {duckdb::TriggerEventType::UPDATE_EVENT};
  trigger.for_each = duckdb::TriggerForEach::ROW;
  trigger.columns = {kId};
  trigger.new_table = "fresh";
  trigger.body = Select(Listed(ColumnRef({"new", "id"})), nullptr);
  trigger.seen.columns = {SeenId()};
  Put(Make(kOrders, kPublicSchemaOid, "orders", Orders("number")));
  EXPECT_EQ(Create(Make(Stored(61), kOrders, "audit", std::move(trigger))),
            "CREATE TRIGGER audit AFTER UPDATE OF number ON public.orders "
            "REFERENCING NEW TABLE AS fresh FOR EACH ROW SELECT "
            "new.number AS id");
}

TEST_F(PrintTest, AJobComesAfterTheRowsAndKeepsItsPath) {
  JobDefinition job;
  job.schedule.interval = {0, 1, 0};
  job.work = "SELECT 'x'";
  job.search_path = "sales, public";
  job.suspended = true;
  const std::string text =
    "CREATE JOB public.nightly EVERY INTERVAL '1 day' SUSPENDED AS ";
  EXPECT_EQ(Create(Make(Stored(90), kPublicSchemaOid, "nightly", job)),
            text + "SELECT 'x'");
  job.quoted = true;
  const std::string quoted = text + "'SELECT ''x'''";
  const auto nightly =
    Make(Stored(90), kPublicSchemaOid, "nightly", std::move(job));
  EXPECT_EQ(Create(nightly), quoted);
  EXPECT_EQ(Create(nightly, Script::BeforeRows), "");
  const auto view = View();
  const auto script = ScriptOf(
    {view, kShop}, ParseSearchPath("public"), kShop,
    [](const Object& object) { return object.If<JobDefinition>(); },
    NothingUsed);
  EXPECT_EQ(script.before_rows, "");
  EXPECT_EQ(script.after_rows, "SET search_path TO 'sales', 'public';\n" +
                                 quoted + ";\nSET search_path TO 'public';\n");
}

TEST_F(PrintTest, AViewPrintsAsItWasWritten) {
  const auto view = ViewOver(Listed(ColumnRef({"id"})), FromOrders());
  EXPECT_EQ(QueryOf(view), "SELECT id FROM public.orders");
  EXPECT_EQ(Create(view),
            "CREATE VIEW public.v AS SELECT id FROM public.orders");
}

TEST_F(PrintTest, ARenamedRelationKeepsItsOldNameAsAnAlias) {
  const auto plain = ViewOver(Listed(ColumnRef({"id"})), FromOrders());
  const auto by_table =
    ViewOver(Listed(ColumnRef({"orders", "id"})), FromOrders());
  const auto by_schema =
    ViewOver(Listed(ColumnRef({"public", "orders", "id"})), FromOrders());
  Put(Make(kOrders, kSales, "invoices", Orders()));
  EXPECT_EQ(QueryOf(plain), "SELECT id FROM \"Sales\".invoices");
  EXPECT_EQ(QueryOf(by_table),
            "SELECT orders.id FROM \"Sales\".invoices AS orders");
  EXPECT_EQ(QueryOf(by_schema),
            "SELECT orders.id FROM \"Sales\".invoices AS orders");
}

TEST_F(PrintTest, ARenamedColumn) {
  const auto unmarked = ViewOver(Listed(ColumnRef({"id"})), FromOrders());
  const auto marked = ViewOver(
    Listed(ColumnRef({"id"}, kId),
           Call("rate", kRate, Listed(ColumnRef({"orders", "id"}, kId))),
           Call("rate", kRate, Listed(ColumnRef({"id", "id", "x"}, kId, 2)))),
    FromOrders());
  Put(Make(kOrders, kPublicSchemaOid, "orders", Orders("number")));
  EXPECT_EQ(QueryOf(unmarked),
            "SELECT id FROM (SELECT number AS id FROM public.orders) AS "
            "orders");
  EXPECT_EQ(QueryOf(marked),
            "SELECT number AS id, public.rate(orders.number), "
            "public.rate((number).id.x) FROM public.orders");
}

TEST_F(PrintTest, AStarKeepsTheColumnsOfItsDay) {
  const auto star = [] { return std::make_unique<duckdb::StarExpression>(); };
  const auto orders = [&](std::vector<duckdb::SeenColumn> columns) {
    auto table = TableOf(*_stored->Find(kOrders), "public", std::move(columns));
    table->seen.complete = true;
    return table;
  };
  const duckdb::SeenColumn note{.name = "note", .column = kNote};
  const duckdb::SeenColumn rowid{.name = "rowid", .is_virtual = true};
  const auto plain = ViewOver(Listed(star()), orders({SeenId(), note}));
  const auto marked =
    ViewOver(Listed(star(), ColumnRef({"id"}, kId)), orders({SeenId(), note}));
  const auto with_rowid = ViewOver(Listed(star(), ColumnRef({"rowid"})),
                                   orders({SeenId(), note, rowid}));
  EXPECT_EQ(QueryOf(plain), "SELECT * FROM public.orders");
  EXPECT_EQ(QueryOf(marked), "SELECT *, id FROM public.orders");
  EXPECT_EQ(QueryOf(with_rowid), "SELECT *, rowid FROM public.orders");

  auto wider = Orders();
  wider.columns.push_back(MakeColumn(Stored(70), "extra"));
  Put(Make(kOrders, kPublicSchemaOid, "orders", std::move(wider)));
  const std::string listed =
    "FROM (SELECT id, note FROM public.orders) AS "
    "orders";
  EXPECT_EQ(QueryOf(plain), "SELECT * " + listed);
  EXPECT_EQ(QueryOf(marked), "SELECT *, id " + listed);
  EXPECT_EQ(QueryOf(with_rowid),
            "SELECT * EXCLUDE (rowid), rowid FROM (SELECT id, note, rowid FROM "
            "public.orders) AS orders");

  Put(Make(kOrders, kPublicSchemaOid, "orders", Orders("number")));
  const std::string renamed =
    "FROM (SELECT number AS id, note FROM "
    "public.orders) AS orders";
  EXPECT_EQ(QueryOf(plain), "SELECT * " + renamed);
  EXPECT_EQ(QueryOf(marked), "SELECT *, id " + renamed);
}

TEST_F(PrintTest, ColumnsKeepTheirPlacesWhenTheTableHasThemInAnotherOrder) {
  const auto orders = [&] {
    return TableOf(*_stored->Find(kOrders), "public",
                   {SeenId(), {.name = "note", .column = kNote}});
  };
  auto complete = orders();
  complete->seen.complete = true;
  const auto star = ViewOver(Listed(std::make_unique<duckdb::StarExpression>()),
                             std::move(complete));
  const auto by_name = ViewOver(
    Listed(ColumnRef({"note"}, kNote), ColumnRef({"id"}, kId)), orders());
  auto aliased = orders();
  aliased->alias = "x";
  aliased->column_name_alias = {"p", "q"};
  const auto by_alias =
    ViewOver(Listed(ColumnRef({"x", "p"}, kId)), std::move(aliased));
  EXPECT_EQ(QueryOf(star), "SELECT * FROM public.orders");
  EXPECT_EQ(QueryOf(by_name), "SELECT note, id FROM public.orders");
  EXPECT_EQ(QueryOf(by_alias), "SELECT x.p FROM public.orders AS x(p, q)");

  auto turned = Orders();
  std::swap(turned.columns.front(), turned.columns.back());
  Put(Make(kOrders, kPublicSchemaOid, "orders", std::move(turned)));
  EXPECT_EQ(QueryOf(star),
            "SELECT * FROM (SELECT id, note FROM public.orders) AS orders");
  EXPECT_EQ(QueryOf(by_name), "SELECT note, id FROM public.orders");
  EXPECT_EQ(QueryOf(by_alias),
            "SELECT x.p FROM (SELECT id, note FROM public.orders) AS x(p, q)");
}

TEST_F(PrintTest, WhatReadsAViewFollowsTheNamesOfItsColumns) {
  constexpr auto kRead = Stored(500);
  constexpr auto kOfId = Stored(510);
  constexpr auto kOfNote = Stored(511);
  ViewDefinition definition;
  definition.query =
    Select(Listed(std::make_unique<duckdb::StarExpression>()),
           TableOf(*_stored->Find(kOrders), "public",
                   {SeenId(), {.name = "note", .column = kNote}}));
  definition.columns = {
    {.oid = kOfId, .name = "id"},
    {.oid = kOfNote, .name = "remark"},
  };
  const auto read = Make(kRead, kPublicSchemaOid, "v", definition);
  Put(read);
  const auto over = [&](std::unique_ptr<duckdb::ParsedExpression> column) {
    ViewDefinition view;
    view.query =
      Select(Listed(std::move(column)),
             TableOf(*read, "public", {{.name = "id", .column = kOfId}}));
    return Make(Stored(501), kPublicSchemaOid, "w", std::move(view));
  };
  const auto marked = over(ColumnRef({"id"}, kOfId));
  const auto unmarked = over(ColumnRef({"id"}));
  IndexDefinition index;
  index.keys = {{.column = kOfId}, {.column = kOfNote}};
  const auto search = Make(Stored(502), kRead, "search", std::move(index), 0);

  Put(Make(kOrders, kPublicSchemaOid, "orders", Orders("number")));
  EXPECT_EQ(QueryOf(marked), "SELECT id FROM public.v");
  EXPECT_EQ(QueryOf(unmarked), "SELECT id FROM public.v");
  EXPECT_EQ(Create(search),
            "CREATE INDEX search ON public.v USING inverted (id, remark) WITH "
            "(reindex_interval = 0)");

  definition.columns.front().name = "code";
  Put(Make(kRead, kPublicSchemaOid, "v", std::move(definition)));
  EXPECT_EQ(QueryOf(marked), "SELECT code AS id FROM public.v");
  EXPECT_EQ(QueryOf(unmarked),
            "SELECT id FROM (SELECT code AS id FROM public.v) AS v");
  EXPECT_EQ(Create(search),
            "CREATE INDEX search ON public.v USING inverted (code, remark) "
            "WITH (reindex_interval = 0)");
  const auto view = View();
  const Printer printer{view, kShop};
  EXPECT_EQ(printer.IndexAttribute(*search, 0), "code");
  EXPECT_EQ(printer.IndexAttribute(*search, 1), "remark");
}

TEST_F(PrintTest, ALaterColumnDoesNotTakeAName) {
  const auto view =
    ViewOver(Listed(ColumnRef({"id"}), ColumnRef({"extra"})), FromOrders());
  auto table = Orders();
  table.columns.push_back(MakeColumn(Stored(70), "extra"));
  Put(Make(kOrders, kPublicSchemaOid, "orders", std::move(table)));
  EXPECT_EQ(QueryOf(view),
            "SELECT id, extra FROM (SELECT id FROM public.orders) AS orders");
}

TEST_F(PrintTest, ARenamedFunctionKeepsTheNameOfItsOutput) {
  const auto view = ViewOver(
    Listed(Call("rate", kRate, Listed(ColumnRef({"id"})))), FromOrders());
  Put(Make(kRate, kSales, "worth", Rate()));
  EXPECT_EQ(QueryOf(view),
            "SELECT \"Sales\".worth(id) AS rate FROM public.orders");
}

TEST_F(PrintTest, AParameterBehindTheNameOfItsFunction) {
  auto function = Rate();
  function.body = StoredExpression{ColumnRef({"rate", "x"}, kRate)};
  EXPECT_EQ(Create(Make(kRate, kPublicSchemaOid, "worth", std::move(function))),
            "CREATE OR REPLACE FUNCTION public.worth(x bigint)\n RETURNS "
            "text\n LANGUAGE sql\nRETURN worth.x");
}

TEST_F(PrintTest, StringsThatNameAnObject) {
  const auto named = [](std::string text, Oid oid) {
    auto constant = duckdb::ConstantExpression::String(std::move(text));
    constant->GetLiteralMutable().named_oid = oid;
    return constant;
  };
  const auto view =
    ViewOver(Listed(Call("a", 0, Listed(named("orders", kOrders))),
                    Call("a", 0, Listed(named("rate(bigint)", kRate))),
                    Call("a", 0, Listed(named("mood[]", kMood))),
                    Call("a", 0, Listed(named("orders_pkey", Stored(15)))),
                    Call("a", 0, Listed(named("other text", 0)))),
             nullptr);
  Put(Make(kOrders, kSales, "orders", Orders()));
  EXPECT_EQ(QueryOf(view),
            "SELECT a('\"Sales\".orders'), a('public.rate(bigint)'), "
            "a('public.mood[]'), a('\"Sales\".orders_pkey'), a('other text')");
}

TEST_F(PrintTest, CommentsOfAnObjectAndItsParts) {
  auto orders = MakeObject(kOrders, kPublicSchemaOid, "orders", Orders());
  orders.header.comment = "it's here";
  orders.header.parts = {
    {.oid = kNote, .comment = "text"},
    {.oid = kId},
    {.oid = Stored(14), .comment = "key"},
    {.oid = Stored(15), .comment = "index"},
  };
  const auto view = View();
  const Printer printer{view, kShop};
  EXPECT_EQ(printer.Comments(orders),
            "COMMENT ON TABLE public.orders IS 'it''s here';\n"
            "COMMENT ON COLUMN public.orders.note IS 'text';\n"
            "COMMENT ON CONSTRAINT orders_pkey ON public.orders IS 'key';\n"
            "COMMENT ON INDEX public.orders_pkey IS 'index';\n");

  ViewDefinition totals;
  totals.columns = {{.oid = Stored(71), .name = "total"}};
  auto of_view =
    MakeObject(Stored(502), kPublicSchemaOid, "totals", std::move(totals));
  of_view.header.parts = {{.oid = Stored(71), .comment = "sum"}};
  EXPECT_EQ(printer.Comments(of_view),
            "COMMENT ON COLUMN public.totals.total IS 'sum';\n");

  auto rate = MakeObject(kRate, kPublicSchemaOid, "rate", Rate());
  rate.header.comment = "r";
  EXPECT_EQ(printer.Comments(rate),
            "COMMENT ON FUNCTION public.rate(bigint) IS 'r';\n");

  TypeDefinition positive;
  positive.type = LogicalType::INTEGER;
  positive.domain.emplace();
  positive.domain->not_null = true;
  positive.domain->not_null_oid = Stored(46);
  positive.domain->not_null_name = "positive_not_null";
  auto domain =
    MakeObject(Stored(42), kPublicSchemaOid, "positive", std::move(positive));
  domain.header.parts = {{.oid = Stored(46), .comment = "n"}};
  EXPECT_EQ(printer.Comments(domain),
            "COMMENT ON CONSTRAINT positive_not_null ON DOMAIN public.positive "
            "IS 'n';\n");
  EXPECT_EQ(printer.ConstraintDefinition(domain, Stored(46)), "NOT NULL");
}

}  // namespace
}  // namespace sdb::catalog
