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

#include <atomic>
#include <chrono>
#include <initializer_list>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/app/async_runtime.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/static_strings.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/transactions.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/tableref/empty.hpp"
#include "server/session/connection.hpp"
#include "tests/server/catalog/objects.hpp"

namespace sdb::catalog {
namespace {

class Client final {
 public:
  Client() = default;
  ~Client() {
    if (Session().HasTransaction()) {
      Session().Rollback(Context());
    }
  }
  Client(const Client&) = delete;
  Client& operator=(const Client&) = delete;

  duckdb::ClientContext& Context() const { return *_connection.context; }
  catalog::Session& Session() const { return Context().Session(); }

  const CatalogView& Begin(Isolation isolation = Isolation::RepeatableRead) {
    Session().Begin(Context(), isolation, false);
    return Next();
  }
  const CatalogView& Next() {
    auto& transaction = Session().Active();
    transaction.BeginStatement();
    transaction.Queried();
    return transaction.View();
  }
  const CatalogView& View() const { return Session().Active().View(); }

  void Apply(Operations operations) {
    Session().Active().Apply(Context(), std::move(operations));
  }
  void Put(ObjectPtr object) {
    Operations operations;
    operations.emplace_back(catalog::Put{std::move(object)});
    Apply(std::move(operations));
  }
  void Drop(Oid oid) {
    Operations operations;
    operations.emplace_back(catalog::Drop{oid});
    Apply(std::move(operations));
  }
  void Commit() { Session().Commit(Context()); }

  int CommitError() {
    try {
      Commit();
    } catch (const irs::SqlException& e) {
      return e.error().errcode;
    }
    return 0;
  }

  int ChangeError(ObjectPtr object) {
    try {
      Put(std::move(object));
    } catch (const irs::SqlException& e) {
      Session().Rollback(Context());
      return e.error().errcode;
    }
    return CommitError();
  }

 private:
  duckdb::Connection _connection;
};

Oid NewOid() { return Transactions::Get().NextOid(); }

SequenceDefinition Numbers(int64_t increment = 1) {
  SequenceDefinition definition;
  definition.type = duckdb::LogicalType::BIGINT;
  definition.increment = increment;
  definition.max = std::numeric_limits<int64_t>::max();
  definition.counter = NewOid();
  return definition;
}

ObjectPtr Renamed(const Object& object, std::string name) {
  auto renamed = std::make_shared<Object>(object);
  renamed->header.name = std::move(name);
  return renamed;
}

template<typename D>
ObjectPtr Changed(const Object& object, D definition) {
  auto changed = std::make_shared<Object>(object);
  changed->definition = std::make_shared<const D>(std::move(definition));
  return changed;
}

ObjectPtr Stepping(const Object& sequence, int64_t increment) {
  auto definition = sequence.As<SequenceDefinition>();
  definition.increment = increment;
  return Changed(sequence, std::move(definition));
}

ObjectPtr Without(const Object& view, size_t column) {
  auto definition = view.As<ViewDefinition>();
  definition.columns.erase(definition.columns.begin() + column);
  return Changed(view, std::move(definition));
}

ViewDefinition Selecting(
  std::vector<std::unique_ptr<duckdb::ParsedExpression>> outputs,
  std::unique_ptr<duckdb::TableRef> from,
  std::initializer_list<std::string_view> names) {
  ViewDefinition view;
  view.query = test::Select(std::move(outputs), std::move(from));
  for (const auto name : names) {
    view.columns.push_back({
      .oid = NewOid(),
      .name = std::string{name},
      .type = duckdb::LogicalType::INTEGER,
    });
  }
  view.rule = NewOid();
  view.row_type = NewOid();
  view.array_type = NewOid();
  return view;
}

class TransactionTest : public ::testing::Test {
 protected:
  void SetUp() final {
    Client client;
    const auto& view = client.Begin();
    _place = FindDatabase(view.Stored(), irs::StaticStrings::kDefaultDatabase);
    ASSERT_NE(_place, 0);
    _schema = NewOid();
    client.Put(test::Make<SchemaDefinition>(_schema, _place, "transactions"));
    client.Commit();
  }

  void TearDown() final {
    Client client;
    const auto& view = client.Begin();
    Operations drops;
    view.Stored().ForEach([&](const ObjectPtr& object) {
      if (object->header.oid == _schema || object->header.parent == _schema) {
        drops.emplace_back(catalog::Drop{object->header.oid});
      }
    });
    client.Apply(std::move(drops));
    client.Commit();
  }

  Oid MakeSequence(std::string name) {
    const auto oid = NewOid();
    Client client;
    client.Begin();
    client.Put(
      test::Make<SequenceDefinition>(oid, _schema, std::move(name), Numbers()));
    client.Commit();
    return oid;
  }

  Oid _place = 0;
  Oid _schema = 0;
};

TEST_F(TransactionTest, AChangeIsSeenByOthersAfterItsCommit) {
  const auto oid = NewOid();
  Client writer;
  Client before;
  Client rereading;
  writer.Begin();
  before.Begin();
  rereading.Begin(Isolation::ReadCommitted);
  writer.Put(test::Make<SequenceDefinition>(oid, _schema, "s", Numbers()));
  EXPECT_TRUE(writer.View().Find(oid));
  EXPECT_FALSE(before.View().Find(oid));
  writer.Commit();
  EXPECT_FALSE(before.Next().Find(oid));
  EXPECT_TRUE(before.View().Newest().Find(oid));
  EXPECT_TRUE(rereading.Next().Find(oid));
  Client after;
  EXPECT_TRUE(after.Begin().Find(oid));
  EXPECT_EQ(after.View().Stored().Find({_schema, NameSet::Relations, "s"}),
            oid);
}

TEST_F(TransactionTest, ARolledBackChangeIsGone) {
  const auto oid = NewOid();
  Client client;
  client.Begin();
  client.Put(test::Make<SequenceDefinition>(oid, _schema, "s", Numbers()));
  client.Session().Rollback(client.Context());
  EXPECT_FALSE(client.Begin().Find(oid));
}

TEST_F(TransactionTest, AnObjectLivesUntilTheEndOfTheTransactionThatSawIt) {
  const auto oid = MakeSequence("s");
  Client reader;
  const auto& object = reader.Begin(Isolation::ReadCommitted).Get(oid);
  for (const auto* name : {"a", "b", "c"}) {
    Client client;
    client.Put(Renamed(client.Begin().Get(oid), name));
    client.Commit();
    reader.Next();
  }
  Transactions::Get().RequestCollect();
  irs::AsyncRuntime::Get().Background().Drain();
  EXPECT_EQ(object.header.name, "s");
  EXPECT_EQ(reader.View().Get(oid).header.name, "c");
}

TEST_F(TransactionTest, WhatNoOneSeesAnymoreIsFreedByTheNextEnd) {
  const auto oid = MakeSequence("s");
  auto& transactions = Transactions::Get();
  auto& background = irs::AsyncRuntime::Get().Background();
  Client reader;
  const std::weak_ptr<const Object> dropped = reader.Begin().Find(oid);
  Client writer;
  writer.Begin();
  writer.Drop(oid);
  writer.Commit();
  background.Drain();
  {
    const WalkGuard walk{transactions.SharedWalks()};
    reader.Commit();
    background.Drain();
  }
  Transactions::Placed placed;
  {
    absl::MutexLock lock{&transactions.SequenceMutex()};
    placed = transactions.Place({});
  }
  transactions.Publish(placed.commit, false, false);
  EXPECT_FALSE(dropped.expired());
  reader.Begin();
  reader.Commit();
  background.Drain();
  EXPECT_TRUE(dropped.expired());
}

TEST_F(TransactionTest, TheFirstOfTwoCommitsWins) {
  const auto oid = MakeSequence("s");
  Client first;
  Client second;
  first.Put(Renamed(first.Begin().Get(oid), "first"));
  second.Put(Renamed(second.Begin().Get(oid), "second"));
  EXPECT_EQ(first.CommitError(), 0);
  EXPECT_EQ(second.CommitError(), ERRCODE_T_R_SERIALIZATION_FAILURE);
  EXPECT_FALSE(second.Session().HasTransaction());
  EXPECT_EQ(second.Begin().Get(oid).header.name, "first");
}

TEST_F(TransactionTest, TheTwoHalvesOfAnObjectChangeApart) {
  const auto oid = MakeSequence("s");
  Client header;
  Client definition;
  header.Put(Renamed(header.Begin().Get(oid), "renamed"));
  definition.Put(Stepping(definition.Begin().Get(oid), 5));
  EXPECT_EQ(header.CommitError(), 0);
  EXPECT_EQ(definition.CommitError(), 0);
  Client after;
  const auto& object = after.Begin().Get(oid);
  EXPECT_EQ(object.header.name, "renamed");
  EXPECT_EQ(object.As<SequenceDefinition>().increment, 5);
}

TEST_F(TransactionTest, TwoObjectsCannotTakeOneName) {
  Client first;
  Client second;
  first.Begin();
  second.Begin();
  first.Put(
    test::Make<SequenceDefinition>(NewOid(), _schema, "same", Numbers()));
  second.Put(
    test::Make<SequenceDefinition>(NewOid(), _schema, "same", Numbers()));
  EXPECT_EQ(first.CommitError(), 0);
  EXPECT_EQ(second.CommitError(), ERRCODE_T_R_SERIALIZATION_FAILURE);
}

TEST_F(TransactionTest, NothingIsMadeInADroppedSchema) {
  Client maker;
  Client dropper;
  maker.Begin();
  dropper.Begin();
  maker.Put(test::Make<SequenceDefinition>(NewOid(), _schema, "s", Numbers()));
  dropper.Drop(_schema);
  EXPECT_EQ(dropper.CommitError(), 0);
  EXPECT_EQ(maker.CommitError(), ERRCODE_T_R_SERIALIZATION_FAILURE);
}

TEST_F(TransactionTest, ASchemaWithSomethingNewIsNotDropped) {
  Client maker;
  Client dropper;
  maker.Begin();
  dropper.Begin();
  maker.Put(test::Make<SequenceDefinition>(NewOid(), _schema, "s", Numbers()));
  dropper.Drop(_schema);
  EXPECT_EQ(maker.CommitError(), 0);
  EXPECT_EQ(dropper.CommitError(), ERRCODE_T_R_SERIALIZATION_FAILURE);
  Client after;
  EXPECT_TRUE(after.Begin().Find(_schema));
}

TEST_F(TransactionTest, AViewLosesOnlyToAChangeOfAColumnItNames) {
  const auto commit = [&](std::string name, const auto& meanwhile) {
    const auto relation = NewOid();
    Client setup;
    setup.Begin();
    setup.Put(test::Make<ViewDefinition>(
      relation, _schema, name,
      Selecting(test::Listed(duckdb::ConstantExpression::Integer(1),
                             duckdb::ConstantExpression::Integer(2)),
                std::make_unique<duckdb::EmptyTableRef>(), {"a", "b"})));
    setup.Commit();
    Client maker;
    Client other;
    const auto& seen = maker.Begin().Get(relation);
    const auto column = seen.As<ViewDefinition>().columns.front().oid;
    maker.Put(test::Make<ViewDefinition>(
      NewOid(), _schema, absl::StrCat("over_", name),
      Selecting(test::Listed(test::ColumnRef(
                  {duckdb::Identifier{name}, duckdb::Identifier{"a"}}, column)),
                test::TableOf(seen, "transactions",
                              {{
                                .name = "a",
                                .column = column,
                                .type = duckdb::LogicalType::INTEGER,
                              }}),
                {"a"})));
    other.Put(meanwhile(other.Begin().Get(relation)));
    EXPECT_EQ(other.CommitError(), 0);
    return maker.CommitError();
  };
  EXPECT_EQ(commit("untouched",
                   [&](const Object&) {
                     return test::Make<SequenceDefinition>(NewOid(), _schema,
                                                           "s", Numbers());
                   }),
            0);
  EXPECT_EQ(
    commit("without_b", [](const Object& view) { return Without(view, 1); }),
    0);
  EXPECT_EQ(
    commit("without_a", [](const Object& view) { return Without(view, 0); }),
    ERRCODE_T_R_SERIALIZATION_FAILURE);
}

TEST_F(TransactionTest, ObjectsOfASessionAreItsOwn) {
  Client owner;
  owner.Begin();
  const auto schema = owner.Session().NextOid();
  const auto sequence = owner.Session().NextOid();
  ASSERT_TRUE(IsSession(schema));
  auto numbers = Numbers();
  numbers.counter = owner.Session().NextOid();
  owner.Put(test::Make<SchemaDefinition>(schema, _place, "own"));
  owner.Put(test::Make<SequenceDefinition>(sequence, schema, "s", numbers));
  owner.Commit();
  EXPECT_TRUE(owner.Begin().Find(sequence));
  EXPECT_EQ(owner.View().Session().Find({schema, NameSet::Relations, "s"}),
            sequence);
  EXPECT_EQ(owner.Session().Sequences().Next(owner.Context(),
                                             owner.View().Get(sequence)),
            1);
  Client other;
  EXPECT_FALSE(other.Begin().Find(sequence));
  owner.Drop(sequence);
  owner.Session().Rollback(owner.Context());
  EXPECT_TRUE(owner.Begin().Find(sequence));
  owner.Session().Discard(owner.Context());
  owner.Commit();
  EXPECT_FALSE(owner.Begin().Find(schema));
}

TEST_F(TransactionTest, CommitsOfSeveralThreadsKeepEveryChange) {
  constexpr size_t kThreads = 8;
  constexpr size_t kRounds = 40;
  const auto shared = MakeSequence("shared");
  std::atomic<size_t> lost{0};
  std::vector<std::vector<Oid>> made(kThreads);
  std::vector<std::thread> threads;
  for (size_t thread = 0; thread != kThreads; ++thread) {
    threads.emplace_back([&, thread] {
      Client client;
      for (size_t round = 0; round != kRounds; ++round) {
        const auto oid = NewOid();
        client.Begin();
        client.Put(test::Make<SequenceDefinition>(
          oid, _schema, absl::StrCat("s_", thread, "_", round), Numbers()));
        ASSERT_EQ(client.CommitError(), 0);
        made[thread].push_back(oid);
        for (;;) {
          const auto& object = client.Begin().Get(shared);
          const auto error = client.ChangeError(
            Stepping(object, object.As<SequenceDefinition>().increment + 1));
          if (error == 0) {
            break;
          }
          ASSERT_EQ(error, ERRCODE_T_R_SERIALIZATION_FAILURE);
          lost.fetch_add(1, std::memory_order_relaxed);
        }
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  Client after;
  const auto& view = after.Begin();
  for (const auto& oids : made) {
    ASSERT_EQ(oids.size(), kRounds);
    EXPECT_TRUE(absl::c_all_of(
      oids, [&](Oid oid) { return static_cast<bool>(view.Find(oid)); }));
  }
  EXPECT_EQ(view.Get(shared).As<SequenceDefinition>().increment,
            1 + static_cast<int64_t>(kThreads * kRounds));
  RecordProperty("lost", static_cast<int>(lost.load()));
}

TEST_F(TransactionTest, AValueOfASequenceIsTakenOnce) {
  constexpr size_t kThreads = 8;
  constexpr size_t kValues = 500;
  const auto oid = MakeSequence("s");
  std::vector<std::vector<int64_t>> taken(kThreads);
  std::vector<std::thread> threads;
  for (auto& values : taken) {
    threads.emplace_back([&] {
      Client client;
      for (size_t i = 0; i != kValues; ++i) {
        const auto& sequence = client.Begin().Get(oid);
        values.push_back(
          client.Session().Sequences().Next(client.Context(), sequence));
        client.Commit();
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  std::vector<int64_t> all;
  for (const auto& values : taken) {
    EXPECT_TRUE(absl::c_is_sorted(values));
    all.append_range(values);
  }
  absl::c_sort(all);
  ASSERT_EQ(all.size(), kThreads * kValues);
  for (size_t i = 0; i != all.size(); ++i) {
    ASSERT_EQ(all[i], static_cast<int64_t>(i) + 1);
  }
}

TEST_F(TransactionTest, ADatabaseThatIsBeingDroppedIsMarkedOnce) {
  Client first;
  Client second;
  const auto& place = first.Begin().Get(_place);
  first.Session().Active().ClaimPlace(place);
  EXPECT_TRUE(Transactions::Get().IsMarked(_place));
  second.Begin();
  EXPECT_THROW(second.Session().Active().ClaimPlace(place), irs::SqlException);
  first.Session().Rollback(first.Context());
  EXPECT_FALSE(Transactions::Get().IsMarked(_place));
  second.Session().Active().ClaimPlace(place);
  second.Session().Rollback(second.Context());
}

TEST_F(TransactionTest, ShowAllTablesUnderConcurrentCreateDrop) {
  const auto deadline =
    std::chrono::steady_clock::now() + std::chrono::seconds{5};
  std::atomic_bool stop = false;
  std::thread writer{[&] {
    duckdb::Connection connection;
    while (!stop.load(std::memory_order_relaxed)) {
      connection.Query("CREATE DATABASE srv_x");
      connection.Query("DROP DATABASE IF EXISTS srv_x");
    }
  }};
  duckdb::Connection reader;
  std::string error;
  while (error.empty() && std::chrono::steady_clock::now() < deadline) {
    const auto result = reader.Query("SHOW ALL TABLES");
    if (result->HasError()) {
      error = result->GetError();
    }
  }
  stop.store(true, std::memory_order_relaxed);
  writer.join();
  EXPECT_EQ(error, "");
}

}  // namespace
}  // namespace sdb::catalog
