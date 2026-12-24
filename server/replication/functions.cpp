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

#include "replication/functions.h"

#include <absl/algorithm/container.h>
#include <absl/base/thread_annotations.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/mutex.h>

#include <cstdint>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/pg/types/pg_lsn.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/definition.h"
#include "catalog/kind.h"
#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/progress.h"
#include "catalog/statement/change.h"
#include "catalog/transaction.h"
#include "catalog/view.h"
#include "pg/connection_context.h"
#include "replication/origin_session.h"
#include "replication/subscription_engine.h"

namespace sdb::replication {
namespace {

using duckdb::idx_t;

constexpr size_t kMaxOriginName = 512;

void ReturnVoid(duckdb::Vector& result) {
  result.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
  duckdb::ConstantVector::SetNull(result, true);
}

class OriginHolders {
 public:
  static OriginHolders& Instance() {
    static OriginHolders holders;
    return holders;
  }

  std::optional<int32_t> Holder(catalog::Oid origin) const {
    absl::MutexLock lock{&_mu};
    const auto it = _holders.find(origin);
    if (it == _holders.end()) {
      return std::nullopt;
    }
    return it->second;
  }

  bool Acquire(catalog::Oid origin, int32_t pid) {
    absl::MutexLock lock{&_mu};
    return _holders.try_emplace(origin, pid).second;
  }

  void Release(catalog::Oid origin, int32_t pid) {
    absl::MutexLock lock{&_mu};
    const auto it = _holders.find(origin);
    if (it != _holders.end() && it->second == pid) {
      _holders.erase(it);
    }
  }

 private:
  mutable absl::Mutex _mu;
  irs::containers::FlatHashMap<catalog::Oid, int32_t> _holders
    ABSL_GUARDED_BY(_mu);
};

}  // namespace

OriginSession::~OriginSession() {
  if (owner) {
    OriginHolders::Instance().Release(origin, pid);
  }
}

namespace {

OriginSession* Session(duckdb::ClientContext& context) {
  return ConnectionContext::Get(context).replication_origin.get();
}

OriginSession& RequireSession(duckdb::ClientContext& context) {
  auto* session = Session(context);
  if (!session) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                    ERR_MSG("no replication origin is configured"));
  }
  return *session;
}

bool IsSubscription(const catalog::Object& origin) {
  return origin.header.kind == catalog::Kind::Subscription;
}

std::optional<catalog::Oid> SubscriptionOf(std::string_view origin) {
  if (!origin.starts_with("pg_")) {
    return std::nullopt;
  }
  const auto digits = origin.substr(3);
  catalog::Oid oid = 0;
  if (digits.empty() || !absl::c_all_of(digits, absl::ascii_isdigit) ||
      !absl::SimpleAtoi(digits, &oid)) {
    return std::nullopt;
  }
  return oid;
}

catalog::ObjectPtr FindOrigin(duckdb::ClientContext& context,
                              std::string_view name) {
  const auto& stored = context.View().Stored();
  if (const auto oid = SubscriptionOf(name)) {
    const auto& subscription = stored.Find(*oid);
    return subscription && IsSubscription(*subscription) ? subscription
                                                         : nullptr;
  }
  return stored.Find(stored.Find({0, catalog::NameSet::Origins, name}));
}

catalog::ObjectPtr RequireOrigin(duckdb::ClientContext& context,
                                 std::string_view name) {
  auto origin = FindOrigin(context, name);
  if (!origin) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
      ERR_MSG("replication origin \"", name, "\" does not exist"));
  }
  return origin;
}

bool WorkerActive(const catalog::Object& origin) {
  return IsSubscription(origin) &&
         origin.RunningAs<SubscriptionState>().IsRunning();
}

void RequireIdle(const catalog::Object& origin) {
  const auto oid = origin.header.oid;
  if (WorkerActive(origin)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_IN_USE),
      ERR_MSG("replication origin with ID ", oid,
              " is already active for the apply worker of subscription \"",
              origin.header.name, "\""));
  }
  if (const auto pid = OriginHolders::Instance().Holder(oid)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_IN_USE),
                    ERR_MSG("replication origin with ID ", oid,
                            " is already active for PID ", *pid));
  }
}

uint64_t RequireLsn(std::string_view text) {
  const auto lsn = irs::pg::ParseLsn(text);
  if (!lsn) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("invalid input syntax for type pg_lsn: \"", text, "\""));
  }
  return *lsn;
}

void ValidateNewName(std::string_view name) {
  if (name == "any" || name == "none" || name.starts_with("pg_")) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_RESERVED_NAME),
      ERR_MSG("replication origin name \"", name, "\" is reserved"),
      ERR_DETAIL("Origin names \"any\", \"none\", and names starting "
                 "with \"pg_\" are reserved."));
  }
  if (name.size() > kMaxOriginName) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("replication origin name is too long"),
      ERR_DETAIL("Replication origin names must be no longer than ",
                 kMaxOriginName, " bytes."));
  }
}

void CreateOrigin(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                  duckdb::Vector& result) {
  auto& context = state.GetContext();
  auto names = args.data[0].Values<duckdb::string_t>();
  auto writer = duckdb::FlatVector::Writer<int64_t>(result, args.size());
  for (auto value : names) {
    if (!value.IsValid()) {
      writer.WriteNull();
      continue;
    }
    const auto name = value.GetValue().AsView();
    ValidateNewName(name);
    if (FindOrigin(context, name)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNIQUE_VIOLATION),
                      ERR_MSG("duplicate key value violates unique constraint "
                              "\"pg_replication_origin_roname_index\""),
                      ERR_DETAIL("Key (roname)=(", name, ") already exists."));
    }
    catalog::Change change{context};
    const auto oid = change.NewOid(/*session=*/false);
    change.PutNamed(std::make_shared<const catalog::Object>(catalog::Object{
      .header = {.oid = oid,
                 .owner = catalog::kBootstrapRole,
                 .kind = catalog::Kind::Origin,
                 .name = std::string{name}},
      .definition = std::make_shared<const catalog::OriginDefinition>(),
    }));
    std::move(change).Apply();
    writer.WriteValue(int64_t{oid});
  }
}

void DropOrigin(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                duckdb::Vector& result) {
  auto& context = state.GetContext();
  for (auto value : args.data[0].Values<duckdb::string_t>()) {
    if (!value.IsValid()) {
      continue;
    }
    const auto origin = RequireOrigin(context, value.GetValue().AsView());
    const auto oid = origin->header.oid;
    if (IsSubscription(*origin)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_IN_USE),
                      ERR_MSG("could not drop replication origin with ID ", oid,
                              ", in use by subscription \"",
                              origin->header.name, "\""));
    }
    if (const auto pid = OriginHolders::Instance().Holder(oid)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_IN_USE),
                      ERR_MSG("could not drop replication origin with ID ", oid,
                              ", in use by PID ", *pid));
    }
    catalog::Change change{context};
    change.Drop(oid);
    std::move(change).Apply();
  }
  ReturnVoid(result);
}

void OriginOid(duckdb::DataChunk& args, duckdb::ExpressionState& state,
               duckdb::Vector& result) {
  auto& context = state.GetContext();
  auto names = args.data[0].Values<duckdb::string_t>();
  auto writer = duckdb::FlatVector::Writer<int64_t>(result, args.size());
  for (auto value : names) {
    const auto origin = value.IsValid()
                          ? FindOrigin(context, value.GetValue().AsView())
                          : nullptr;
    if (!origin) {
      writer.WriteNull();
      continue;
    }
    writer.WriteValue(int64_t{origin->header.oid});
  }
}

void WriteLsn(duckdb::VectorWriter<duckdb::string_t>& writer, uint64_t lsn) {
  if (lsn == 0) {
    writer.WriteNull();
    return;
  }
  const auto text = irs::pg::FormatLsn(lsn);
  writer.WriteValue(duckdb::string_t{text});
}

void OriginProgress(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                    duckdb::Vector& result) {
  auto& context = state.GetContext();
  auto names = args.data[0].Values<duckdb::string_t>();
  auto writer =
    duckdb::FlatVector::Writer<duckdb::string_t>(result, args.size());
  for (auto value : names) {
    if (!value.IsValid()) {
      writer.WriteNull();
      continue;
    }
    const auto origin = RequireOrigin(context, value.GetValue().AsView());
    WriteLsn(writer, context.Transaction().ProgressOf(*origin).position);
  }
}

void AdvanceOrigin(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                   duckdb::Vector& result) {
  auto& context = state.GetContext();
  auto names = args.data[0].Values<duckdb::string_t>();
  auto lsns = args.data[1].Values<duckdb::string_t>();
  for (idx_t i = 0; i < args.size(); ++i) {
    if (!names[i].IsValid() || !lsns[i].IsValid()) {
      continue;
    }
    const auto lsn = RequireLsn(lsns[i].GetValue().AsView());
    const auto origin = RequireOrigin(context, names[i].GetValue().AsView());
    RequireIdle(*origin);
    context.Transaction().Advance(origin, {.position = lsn, .assign = true});
  }
  ReturnVoid(result);
}

void SetupSession(duckdb::ClientContext& context, std::string_view name,
                  int32_t acquired_by) {
  auto& connection = ConnectionContext::Get(context);
  if (connection.replication_origin) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_IN_USE),
      ERR_MSG("cannot setup replication origin when one is already setup"));
  }
  const auto origin = RequireOrigin(context, name);
  const auto oid = origin->header.oid;
  const auto pid = connection.GetBackendPid();
  auto& holders = OriginHolders::Instance();
  if (acquired_by != 0) {
    if (holders.Holder(oid) != acquired_by) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_IN_USE),
                      ERR_MSG("could not find replication state slot for "
                              "replication origin with OID ",
                              oid, " which was acquired by ", acquired_by));
    }
  } else if (WorkerActive(*origin) || !holders.Acquire(oid, pid)) {
    RequireIdle(*origin);
  }
  connection.replication_origin = std::make_unique<OriginSession>(
    oid, std::string{name}, pid, acquired_by == 0);
}

void SessionSetup(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                  duckdb::Vector& result) {
  auto& context = state.GetContext();
  auto names = args.data[0].Values<duckdb::string_t>();
  for (idx_t i = 0; i < args.size(); ++i) {
    if (!names[i].IsValid()) {
      continue;
    }
    int32_t acquired_by = 0;
    if (args.ColumnCount() > 1) {
      auto pids = args.data[1].Values<int32_t>();
      if (!pids[i].IsValid()) {
        continue;
      }
      acquired_by = pids[i].GetValue();
    }
    SetupSession(context, names[i].GetValue().AsView(), acquired_by);
  }
  ReturnVoid(result);
}

void SessionReset(duckdb::DataChunk&, duckdb::ExpressionState& state,
                  duckdb::Vector& result) {
  auto& context = state.GetContext();
  context.Transaction().ForgetPosition(RequireSession(context).origin);
  ConnectionContext::Get(context).replication_origin.reset();
  ReturnVoid(result);
}

void SessionIsSetup(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                    duckdb::Vector& result) {
  auto& context = state.GetContext();
  const bool is_setup = Session(context) != nullptr;
  auto writer = duckdb::FlatVector::Writer<bool>(result, args.size());
  for (idx_t i = 0; i < args.size(); ++i) {
    writer.WriteValue(is_setup);
  }
}

void SessionProgress(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                     duckdb::Vector& result) {
  auto& context = state.GetContext();
  const auto origin = FindOrigin(context, RequireSession(context).name);
  const auto lsn =
    origin ? context.Transaction().ProgressOf(*origin).position : 0;
  auto writer =
    duckdb::FlatVector::Writer<duckdb::string_t>(result, args.size());
  for (idx_t i = 0; i < args.size(); ++i) {
    WriteLsn(writer, lsn);
  }
}

void XactSetup(duckdb::DataChunk& args, duckdb::ExpressionState& state,
               duckdb::Vector& result) {
  auto& context = state.GetContext();
  const auto& session = RequireSession(context);
  auto lsns = args.data[0].Values<duckdb::string_t>();
  for (idx_t i = 0; i < args.size(); ++i) {
    if (!lsns[i].IsValid()) {
      continue;
    }
    const auto lsn = RequireLsn(lsns[i].GetValue().AsView());
    const auto origin = RequireOrigin(context, session.name);
    auto& transaction = context.Transaction();
    transaction.ForgetPosition(origin->header.oid);
    transaction.Advance(origin, {.position = lsn});
  }
  ReturnVoid(result);
}

void XactReset(duckdb::DataChunk&, duckdb::ExpressionState& state,
               duckdb::Vector& result) {
  auto& context = state.GetContext();
  if (const auto* session = Session(context)) {
    context.Transaction().ForgetPosition(session->origin);
  }
  ReturnVoid(result);
}

void ResetSubscriptionStats(duckdb::DataChunk& args,
                            duckdb::ExpressionState& state,
                            duckdb::Vector& result) {
  const auto& stored = state.GetContext().View().Stored();
  const auto reset = [](const catalog::ObjectPtr& object) {
    if (object && IsSubscription(*object)) {
      object->RunningAs<SubscriptionState>().ResetStats();
    }
  };
  auto ids = args.data[0].Values<int64_t>();
  for (idx_t i = 0; i < args.size(); ++i) {
    const auto id = ids[i];
    if (!id.IsValid()) {
      stored.ForEach(reset);
      continue;
    }
    if (id.GetValue() == 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("invalid subscription OID 0"));
    }
    reset(stored.Find(static_cast<catalog::Oid>(id.GetValue())));
  }
  ReturnVoid(result);
}

void Register(duckdb::BuiltinFunctions& loader, const char* name,
              std::vector<duckdb::LogicalType> args, duckdb::LogicalType result,
              duckdb::scalar_function_t function, bool special_nulls = false) {
  duckdb::ScalarFunction scalar{name, std::move(args), std::move(result),
                                function};
  if (special_nulls) {
    scalar.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  }
  scalar.SetVolatile();
  scalar.SetFallible();
  scalar.required_capability = duckdb::RoleCapability::Superuser;
  loader.AddFunction(std::move(scalar));
}

}  // namespace

void RegisterReplicationFunctions(duckdb::BuiltinFunctions& loader) {
  const auto text = duckdb::LogicalType::VARCHAR;
  const auto boolean = duckdb::LogicalType::BOOLEAN;
  Register(loader, "pg_stat_reset_subscription_stats", {irs::pg::OID()},
           irs::pg::VOID(), ResetSubscriptionStats, true);
  Register(loader, "pg_replication_origin_create", {text}, irs::pg::OID(),
           CreateOrigin);
  Register(loader, "pg_replication_origin_drop", {text}, irs::pg::VOID(),
           DropOrigin);
  Register(loader, "pg_replication_origin_oid", {text}, irs::pg::OID(),
           OriginOid);
  Register(loader, "pg_replication_origin_progress", {text, boolean}, text,
           OriginProgress);
  Register(loader, "pg_replication_origin_advance", {text, text},
           irs::pg::VOID(), AdvanceOrigin);
  Register(loader, "pg_replication_origin_session_setup", {text},
           irs::pg::VOID(), SessionSetup);
  Register(loader, "pg_replication_origin_session_setup",
           {text, duckdb::LogicalType::INTEGER}, irs::pg::VOID(), SessionSetup);
  Register(loader, "pg_replication_origin_session_reset", {}, irs::pg::VOID(),
           SessionReset);
  Register(loader, "pg_replication_origin_session_is_setup", {}, boolean,
           SessionIsSetup);
  Register(loader, "pg_replication_origin_session_progress", {boolean}, text,
           SessionProgress);
  Register(loader, "pg_replication_origin_xact_setup",
           {text, duckdb::LogicalType::TIMESTAMP_TZ}, irs::pg::VOID(),
           XactSetup);
  Register(loader, "pg_replication_origin_xact_reset", {}, irs::pg::VOID(),
           XactReset);
}

}  // namespace sdb::replication
