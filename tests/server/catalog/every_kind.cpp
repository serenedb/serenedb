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

#include "tests/server/catalog/every_kind.hpp"

#include <memory>
#include <string>
#include <utility>

#include "iresearch/types/value.hpp"
#include "server/storage/index_form.hpp"
#include "tests/server/catalog/objects.hpp"

namespace sdb::catalog::test {
namespace {

constexpr auto kRole = Stored(1);
constexpr auto kOwner = Stored(2);
constexpr auto kTablespace = Stored(3);
constexpr auto kSecret = Stored(4);
constexpr auto kDatabase = Stored(5);
constexpr auto kSchema = Stored(6);
constexpr auto kTable = Stored(7);
constexpr auto kType = Stored(8);
constexpr auto kFunction = Stored(9);
constexpr auto kSequence = Stored(10);
constexpr auto kDictionary = Stored(11);
constexpr auto kIndex = Stored(12);
constexpr auto kId = Stored(100);
constexpr auto kBody = Stored(101);
constexpr auto kKey = Stored(102);
constexpr uint32_t kStorageNumbers = 500'000;

duckdb::LogicalType Mood() {
  return duckdb::LogicalType{duckdb::LogicalTypeId::VARCHAR}.WithOid(
    kType, "mood", Stored(130));
}

RoleDefinition Role() {
  RoleDefinition role;
  role.options = RoleOption::Login | RoleOption::CreateDb;
  role.connection_limit = 5;
  role.valid_until = duckdb::timestamp_tz_t{1'700'000'000};
  role.password = "SCRAM-SHA-256$4096:salt$stored:server";
  return role;
}

MembershipDefinition Membership() {
  MembershipDefinition membership;
  membership.role = kOwner;
  membership.member = kRole;
  membership.grantor = Stored(13);
  membership.admin_option = true;
  membership.inherit_option = false;
  return membership;
}

SettingDefinition Setting() {
  SettingDefinition setting;
  setting.database = kDatabase;
  setting.role = kRole;
  setting.values = {{"search_path", "a, b"}, {"work_mem", "1GB"}};
  return setting;
}

DefaultPrivilegesDefinition DefaultPrivileges() {
  DefaultPrivilegesDefinition privileges;
  privileges.role = kRole;
  privileges.schema = kSchema;
  privileges.objects = Kind::Table;
  return privileges;
}

TablespaceDefinition Tablespace() {
  TablespaceDefinition tablespace;
  tablespace.location = "/data/fast";
  return tablespace;
}

SecretDefinition Secret() {
  SecretDefinition secret;
  secret.type = "s3";
  secret.provider = "config";
  secret.scope = {"s3://a", "s3://b"};
  secret.options = {{"key_id", duckdb::Value{"key"}}};
  secret.redacted = {"secret"};
  return secret;
}

DatabaseDefinition Database() {
  DatabaseDefinition database;
  database.tablespace = kTablespace;
  database.connection_limit = 7;
  database.allow_connections = false;
  database.options = {{"block_size", duckdb::Value::BIGINT(16'384)}};
  return database;
}

ServerDefinition Server() {
  ServerDefinition server;
  server.wrapper = Stored(14);
  server.secret = kSecret;
  server.options = {{"host", duckdb::Value{"db"}},
                    {"port", duckdb::Value::INTEGER(5432)}};
  server.type = "type";
  server.version = "16";
  return server;
}

SubscriptionDefinition Subscription() {
  SubscriptionDefinition subscription;
  subscription.connection = "host=publisher";
  subscription.publications = {"p1", "p2"};
  subscription.tables = {{"public", "orders"}};
  subscription.slot = "slot";
  subscription.origin = SubscriptionDefinition::Origin::None;
  subscription.synchronous_commit =
    SubscriptionDefinition::SynchronousCommit::RemoteApply;
  subscription.binary = true;
  subscription.failover = true;
  return subscription;
}

TableDefinition Table() {
  TableDefinition table;
  auto id = MakeColumn(kId, "id", duckdb::LogicalType::BIGINT);
  id.content = Column::Content::Default;
  id.value = Call("nextval", 0, Listed([] {
                    auto name =
                      duckdb::ConstantExpression::String("public.numbers");
                    name->GetLiteralMutable().named_oid = kSequence;
                    return name;
                  }()));
  auto body = MakeColumn(kBody, "body", Mood());
  body.compression = duckdb::CompressionType::COMPRESSION_ZSTD;
  body.compression_level = 3;
  auto twice = MakeColumn(Stored(103), "twice");
  twice.content = Column::Content::Stored;
  twice.value = Call("double", kFunction, Listed(ColumnRef({"id"}, kId)));
  table.columns = {std::move(id), std::move(body), std::move(twice)};
  for (auto& column : table.columns) {
    column.storage += kStorageNumbers;
  }
  table.constraints = {
    {
      .oid = Stored(104),
      .index = kKey,
      .type = Constraint::Type::Primary,
      .name = "orders_pkey",
      .columns = {kId},
    },
    {
      .oid = Stored(105),
      .referenced_table = kTable,
      .referenced_key = Stored(104),
      .type = Constraint::Type::Foreign,
      .check_mode = duckdb::ConstraintCheckMode::DEFERRED,
      .name = "orders_body_fkey",
      .columns = {kBody},
      .referenced_columns = {kId},
    },
    {
      .oid = Stored(106),
      .type = Constraint::Type::Check,
      .validated = false,
      .name = "positive",
      .columns = {kId},
      .check = Call("is_positive", kFunction, Listed(ColumnRef({"id"}, kId))),
    },
  };
  table.sort = {{
    .expression = ColumnRef({"id"}, kId),
    .order = duckdb::OrderType::DESCENDING,
    .nulls = duckdb::OrderByNullType::NULLS_FIRST,
  }};
  table.options = {{"compaction_interval", duckdb::Value::BIGINT(0)}};
  table.tablespace = kTablespace;
  table.row_type = Stored(107);
  table.array_type = Stored(108);
  return table;
}

ViewDefinition View(const Object& table) {
  ViewDefinition view;
  view.query =
    Select(Listed(ColumnRef({"orders", "id"}),
                  Call("double", kFunction, Listed(ColumnRef({"id"})))),
           TableOf(table, "public",
                   {
                     {
                       .name = "id",
                       .column = kId,
                       .type = duckdb::LogicalType::BIGINT,
                     },
                     {
                       .name = "rowid",
                       .is_virtual = true,
                       .type = duckdb::LogicalType::BIGINT,
                     },
                   }));
  view.names = {"id", "twice"};
  view.columns = {
    {.oid = Stored(110), .name = "id", .type = duckdb::LogicalType::BIGINT},
    {.oid = Stored(111), .name = "twice", .type = Mood()},
  };
  view.rule = Stored(112);
  view.row_type = Stored(113);
  view.array_type = Stored(114);
  view.security_invoker = true;
  view.secure = true;
  return view;
}

SequenceDefinition Sequence() {
  SequenceDefinition sequence;
  sequence.type = duckdb::LogicalType::INTEGER;
  sequence.start = 10;
  sequence.increment = 5;
  sequence.max = 1'000;
  sequence.cache = 20;
  sequence.table = kTable;
  sequence.column = kId;
  sequence.counter = Stored(115);
  sequence.cycle = true;
  return sequence;
}

TypeDefinition Type() {
  TypeDefinition type;
  type.type = duckdb::LogicalType::INTEGER;
  type.domain.emplace();
  type.domain->default_value = duckdb::ConstantExpression::Integer(1);
  type.domain->checks = {{
    .oid = Stored(120),
    .validated = false,
    .name = "mood_check",
    .expression = Call("is_positive", kFunction, Listed(ColumnRef({"value"}))),
  }};
  type.domain->not_null = true;
  type.array_type = Stored(130);
  return type;
}

FunctionDefinition Function() {
  FunctionDefinition function;
  function.parameters = {
    {.name = "x", .type = Mood()},
    {
      .name = "y",
      .type = duckdb::LogicalType::INTEGER,
      .default_value = duckdb::ConstantExpression::Integer(2),
      .mode = Parameter::Mode::InOut,
    },
  };
  function.result = {{.name = "r", .type = Mood()}};
  function.body =
    StoredExpression{Call("double", kFunction, Listed(ColumnRef({"y"})))};
  function.search_path = "a, b";
  function.volatility = FunctionDefinition::Volatility::Stable;
  function.returns_set = true;
  function.strict = true;
  function.security_definer = true;
  return function;
}

DictionaryDefinition Dictionary() {
  DictionaryDefinition dictionary;
  dictionary.stages = Call("split_text", 0, {});
  dictionary.features = 3;
  return dictionary;
}

JobDefinition Job() {
  JobDefinition job;
  job.schedule.interval = {1, 2, 3};
  job.schedule.offset = {0, 0, 5};
  job.schedule.kind = duckdb::JobScheduleKind::AFTER;
  job.schedule.concurrent = true;
  job.work = kIndex;
  job.place = kDatabase;
  job.search_path = "public";
  job.suspended = true;
  return job;
}

IndexDefinition Index() {
  IndexDefinition index;
  index.keys = {
    {
      .column = kBody,
      .dictionary = kDictionary,
      .options = {{"weight", duckdb::Value::INTEGER(2)}},
    },
    {
      .expression = Call("double", kFunction, Listed(ColumnRef({"id"}, kId))),
      .order = duckdb::OrderType::DESCENDING,
    },
  };
  index.included = {{
    .column = kId,
    .compression = duckdb::CompressionType::COMPRESSION_ZSTD,
    .compression_level = 4,
    .distinct = irs::DistinctStats::Exact,
  }};
  index.predicate =
    Call("is_positive", kFunction, Listed(ColumnRef({"id"}, kId)));
  index.options = {{"reindex_interval", duckdb::Value::BIGINT(5)}};
  index.seen.schema = "public";
  index.seen.name = "orders";
  index.seen.columns = {{.name = "id", .column = kId}};
  index.used = {kType};
  index.form = std::make_shared<const search::IndexForm>(
    search::IndexForm{.keys = {{.type = Mood()}}});
  index.tablespace = kTablespace;
  index.unique = true;
  return index;
}

TriggerDefinition Trigger(const Object& table) {
  TriggerDefinition trigger;
  trigger.events = {duckdb::TriggerEventType::INSERT_EVENT,
                    duckdb::TriggerEventType::UPDATE_EVENT};
  trigger.columns = {kBody};
  trigger.old_table = "before";
  trigger.new_table = "after";
  trigger.body =
    Select(Listed(ColumnRef({"new", "id"}, kId)),
           TableOf(table, "public", {{.name = "id", .column = kId}}));
  trigger.seen.name = "orders";
  trigger.seen.columns = {{.name = "id", .column = kId}};
  trigger.timing = duckdb::TriggerTiming::BEFORE;
  trigger.for_each = duckdb::TriggerForEach::ROW;
  trigger.firing = duckdb::TriggerFiring::ALWAYS;
  return trigger;
}

}  // namespace

std::vector<ObjectPtr> EveryKind() {
  WrapperGrantsDefinition wrapper;
  wrapper.wrapper = Stored(14);
  auto table = MakeObject(kTable, kSchema, "orders", Table(), kOwner);
  table.header.grants_given = true;
  table.header.comment = "all orders";
  table.header.grants = {{
    .role = kRole,
    .grantor = kOwner,
    .rights = AclMode::Select | AclMode::Insert,
    .options = AclMode::Select,
  }};
  table.header.parts = {{
    .oid = kBody,
    .comment = "what was ordered",
    .grants = {{.role = kRole, .grantor = kOwner, .rights = AclMode::Update}},
  }};
  const auto orders = std::make_shared<const Object>(std::move(table));
  return {
    Make(kRole, 0, "alice", Role(), 0),
    Make(Stored(20), 0, "", Membership(), 0),
    Make(Stored(21), 0, "", Setting(), 0),
    Make(Stored(22), kDatabase, "", DefaultPrivileges(), 0),
    Make(kTablespace, 0, "fast", Tablespace(), kOwner),
    Make(kSecret, 0, "bucket", Secret(), kOwner),
    Make(kDatabase, 0, "shop", Database(), kOwner),
    Make(Stored(23), 0, "lake", Server(), kOwner),
    Make(Stored(24), 0, "", wrapper, 0),
    Make<OriginDefinition>(Stored(25), 0, "origin", {}, 0),
    Make<SchemaDefinition>(kSchema, kDatabase, "public", {}, kOwner),
    Make(Stored(26), kDatabase, "feed", Subscription(), kOwner),
    orders,
    Make(Stored(27), kSchema, "ids", View(*orders), kOwner),
    Make(kSequence, kSchema, "numbers", Sequence(), kOwner),
    Make(kType, kSchema, "mood", Type(), kOwner),
    Make(kFunction, kSchema, "double", Function(), kOwner),
    Make(kDictionary, kSchema, "words", Dictionary(), kOwner),
    Make(Stored(28), kSchema, "nightly", Job(), kOwner),
    Make(kIndex, kTable, "orders_body", Index(), 0),
    Make(Stored(29), kTable, "audit", Trigger(*orders), 0),
  };
}

}  // namespace sdb::catalog::test
