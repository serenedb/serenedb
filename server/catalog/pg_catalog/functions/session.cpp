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

#include <atomic>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/runtime/config.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/app/build.hpp"
#include "server/app/version.hpp"
#include "server/catalog/system/function_registry.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/network/auth/login.hpp"
#include "server/network/cancel_registry.hpp"
#include "server/network/tls_context.hpp"
#include "server/planner/binder.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/progress/registry.hpp"
#include "server/session/settings/settings.hpp"

namespace sdb::pg {
namespace {

std::string_view UserOf(const Session& session, catalog::Oid role) {
  const auto name = RoleName(session.View(), role);
  return name.empty() ? ConnectionContext::Get(*session.context).User() : name;
}

std::string_view CurrentUser(const Session& session) {
  return UserOf(session, session.lookup.ActsAs().current_user->role);
}

std::string_view SessionUser(const Session& session) {
  return UserOf(
    session, ConnectionContext::Get(*session.context).Session().SessionRole());
}

duckdb::Value SystemUser(duckdb::ClientContext& context) {
  const auto user = ConnectionContext::Get(context).SystemUser();
  return user.empty() ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                      : duckdb::Value{user};
}

int32_t BackendPid(duckdb::ClientContext& context) {
  return ConnectionContext::Get(context).GetBackendPid();
}

template<bool Client>
duckdb::Value InetAddress(duckdb::ClientContext& context) {
  const auto& network =
    ConnectionContext::Get(context).ProgressSource()->network;
  const std::string_view address =
    !network ? std::string_view{}
    : Client ? std::string_view{network->address}
             : std::string_view{network->server_address};
  return address.empty()
           ? duckdb::Value{irs::pg::INET()}
           : duckdb::Value{address}.CastAs(context, irs::pg::INET());
}

template<bool Client>
duckdb::Value InetPort(duckdb::ClientContext& context) {
  const auto& network =
    ConnectionContext::Get(context).ProgressSource()->network;
  const auto port = !network ? -1
                    : Client ? network->port
                             : network->server_port;
  return port < 0 ? duckdb::Value{duckdb::LogicalType::INTEGER}
                  : duckdb::Value::INTEGER(port);
}

std::string Version() {
  return absl::StrCat("PostgreSQL ", kPgServerVersion, " (SereneDB ",
                      SERENEDB_VERSION, ")");
}

duckdb::Value StartTime() {
  static const auto kStart = duckdb::Value::TIMESTAMPTZ(
    duckdb::timestamp_tz_t{duckdb::Timestamp::GetCurrentTimestamp()});
  return kStart;
}

duckdb::Value StatementTimestamp(duckdb::ClientContext& context) {
  const auto status =
    ConnectionContext::Get(context).ProgressSource()->status.Read();
  return duckdb::Value::TIMESTAMPTZ(
    duckdb::timestamp_tz_t{status.query_start_us});
}

void ClockTimestamp(duckdb::DataChunk& args, duckdb::ExpressionState&,
                    duckdb::Vector& result) {
  auto moments = duckdb::FlatVector::Writer<duckdb::timestamp_tz_t>(
    result, duckdb::count_t(args.size()));
  for (duckdb::idx_t row = 0; row < args.size(); ++row) {
    moments.WriteValue(
      duckdb::timestamp_tz_t{duckdb::Timestamp::GetCurrentTimestamp()});
  }
}

bool ReloadConfiguration(duckdb::ClientContext& context) {
  auto errors = network::pg::ReloadAuthConfig();
  errors.append_range(std::views::as_rvalue(network::ReloadListenerTls()));
  for (const auto& error : errors) {
    context.WarnUser(error);
  }
  return true;
}

template<bool Terminate>
[[noreturn]] void ThrowSignalDenied(std::string_view detail) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                  ERR_MSG(Terminate ? "permission denied to terminate process"
                                    : "permission denied to cancel query"),
                  ERR_DETAIL(detail));
}

template<bool Terminate>
bool Signal(const Session& session, int32_t pid) {
  auto* registry = ConnectionContext::Get(*session.context).GetCancelRegistry();
  const auto token =
    registry ? registry->FindByPid(static_cast<uint32_t>(pid)) : nullptr;
  if (!token) {
    return false;
  }
  const auto& caller = session.Role();
  const auto role = token->Role();
  const auto* target = session.View().Newest().Roles().Find(role);
  if (role == 0 || (target && target->superuser)) {
    if (!caller.superuser) {
      ThrowSignalDenied<Terminate>(
        Terminate ? "Only roles with the SUPERUSER attribute may terminate "
                    "processes of roles with the SUPERUSER attribute."
                  : "Only roles with the SUPERUSER attribute may cancel "
                    "queries of roles with the SUPERUSER attribute.");
    }
  } else if (!caller.MemberOf(role) &&
             !caller.Uses(duckdb::RoleCapability::SignalBackend)) {
    ThrowSignalDenied<Terminate>(
      Terminate
        ? "Only roles with privileges of the role whose process is being "
          "terminated or with privileges of the \"pg_signal_backend\" role "
          "may terminate this process."
        : "Only roles with privileges of the role whose query is being "
          "canceled or with privileges of the \"pg_signal_backend\" role may "
          "cancel this query.");
  }
  if constexpr (Terminate) {
    token->Terminate();
  } else {
    token->Cancel();
  }
  return true;
}

template<bool Terminate>
bool SignalBackend(const Session& session, int32_t pid) {
  const bool found = Signal<Terminate>(session, pid);
  if (!found) {
    session.context->WarnUser(
      absl::StrCat("PID ", pid, " is not a PostgreSQL backend process"));
  }
  return found;
}

std::optional<std::string> CurrentSetting(const Session& session,
                                          std::string_view name,
                                          bool missing_ok) {
  auto text = SessionSettings::FindText(*session.context, session.scope, name);
  if (!text && !missing_ok) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
      ERR_MSG("unrecognized configuration parameter \"", name, "\""));
  }
  return text;
}

[[noreturn]] void ThrowCannotSet(std::string_view name,
                                 std::string_view where) {
  const auto* option = duckdb::RuntimeConfig::GetOptionByName(name);
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                  ERR_MSG("cannot set parameter \"",
                          option ? option->name : name, "\" within ", where));
}

template<bool Restricted>
void SetConfigFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                       duckdb::Vector& result) {
  const auto& session = SessionOf(state);
  auto& context = *session.context;
  const auto& caller = session.Role();
  const auto names = args.data[0].Values<duckdb::string_t>();
  const auto values = args.data[1].Values<duckdb::string_t>();
  const auto locals = args.data[2].Values<bool>();
  const auto apply = [&](duckdb::idx_t row) -> std::string {
    const auto name = names[row];
    if (!name.IsValid()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                      ERR_MSG("SET requires parameter name"));
    }
    const auto setting = name.GetValue().AsView();
    if constexpr (Restricted) {
      ThrowCannotSet(setting, "security-restricted operation");
    } else {
      if (session.lookup.ActsAs().security_definer) {
        if (const auto access = SessionSettings::GetAccess(setting);
            access && access->session_identity) {
          ThrowCannotSet(setting, "security-definer function");
        }
      }
      const auto local = locals[row];
      const auto scope = local.IsValid() && local.GetValue()
                           ? duckdb::SetScope::LOCAL
                           : duckdb::SetScope::AUTOMATIC;
      if (const auto value = values[row]; value.IsValid()) {
        SessionSettings::Change(context, setting, scope,
                                duckdb::Value{value.GetValue().AsView()},
                                &caller);
      } else {
        SessionSettings::Reset(context, setting, scope, &caller);
      }
      SDB_PARK_ONCE_ON_FAILURE("set_config_applied");
      return SessionSettings::FindText(context, session.scope, setting)
        .value_or(std::string{});
    }
  };
  if (absl::c_all_of(args.data, [](const duckdb::Vector& vector) {
        return vector.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR;
      })) {
    result.Reference(duckdb::Value{apply(0)}, duckdb::count_t(args.size()));
    return;
  }
  auto out = duckdb::FlatVector::Writer<duckdb::string_t>(result, args.size());
  for (duckdb::idx_t row = 0; row < args.size(); ++row) {
    out.WriteValue(duckdb::string_t{apply(row)});
  }
}

std::unique_ptr<duckdb::FunctionData> BindSetConfig(
  duckdb::BindScalarFunctionInput& input) {
  if (input.HasBinder() && input.GetBinder().Scope().restricted) {
    input.GetBoundFunction().SetFunctionCallback(SetConfigFunction<true>);
  }
  return nullptr;
}

duckdb::ScalarFunction SetConfig() {
  const duckdb::LogicalType text{duckdb::LogicalType::VARCHAR};
  auto function = SessionScalar({text, text, duckdb::LogicalType::BOOLEAN},
                                text, SetConfigFunction<false>);
  function.SetBindCallback(BindSetConfig);
  function.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  function.SetRequiresOrderedExecution(true);
  function.SetParallelUnsafe(true);
  return function;
}

}  // namespace

bool TerminateBackend(duckdb::ClientContext& context, int32_t pid) {
  return Signal<true>(MakeSession(&context), pid);
}

void RegisterSessionFunctions(duckdb::BuiltinFunctions& loader) {
  using enum duckdb::FunctionStability;
  const auto inet = irs::pg::INET();
  const auto name = irs::pg::NAME();
  const auto text = duckdb::LogicalType::VARCHAR;
  const auto boolean = duckdb::LogicalType::BOOLEAN;
  const auto int4 = duckdb::LogicalType::INTEGER;
  const auto timestamptz = duckdb::LogicalType::TIMESTAMP_TZ;
  StartTime();
  auto reload = Scalar<&ReloadConfiguration>({}, boolean);
  reload.required_capability = duckdb::RoleCapability::Superuser;

  RegisterScalars(
    loader,
    {
      {"current_user", Scalar<&CurrentUser>({}, name)},
      {"current_role", Scalar<&CurrentUser>({}, name)},
      {"session_user", Scalar<&SessionUser>({}, name)},
      {"system_user", Scalar<&SystemUser>({}, text)},
      {"pg_backend_pid", Scalar<&BackendPid>({}, int4)},
      {"inet_client_addr", Scalar<&InetAddress<true>>({}, inet)},
      {"inet_server_addr", Scalar<&InetAddress<false>>({}, inet)},
      {"inet_client_port", Scalar<&InetPort<true>>({}, int4)},
      {"inet_server_port", Scalar<&InetPort<false>>({}, int4)},
      {"version", Scalar<&Version>({}, text)},
      {"pg_postmaster_start_time", Scalar<&StartTime>({}, timestamptz),
       CONSISTENT},
      {"pg_conf_load_time", Scalar<&StartTime>({}, timestamptz), CONSISTENT},
      {"statement_timestamp", Scalar<&StatementTimestamp>({}, timestamptz)},
      {"clock_timestamp",
       duckdb::ScalarFunction{{}, timestamptz, ClockTimestamp}, VOLATILE},
      {"pg_reload_conf", std::move(reload), VOLATILE},
      {.name = "pg_cancel_backend",
       .function = Scalar<&SignalBackend<false>>({int4}, boolean),
       .stability = VOLATILE,
       .fallible = true},
      {.name = "pg_terminate_backend",
       .function = Scalar<&SignalBackend<true>>({int4}, boolean),
       .stability = VOLATILE,
       .fallible = true},
      {.name = "current_setting",
       .function = Scalar<&CurrentSetting>({text, boolean}, text),
       .fallible = true},
      {.name = "set_config",
       .function = SetConfig(),
       .stability = VOLATILE,
       .fallible = true},
    });
}

}  // namespace sdb::pg
