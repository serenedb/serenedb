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

#include "jobs/scheduler.h"

#include <absl/cleanup/cleanup.h>
#include <absl/numeric/int128.h>
#include <absl/strings/str_cat.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>

#include <functional>
#include <iresearch/catalog/catalog.hpp>
#include <iresearch/catalog/catalog_entry/database_entry.hpp>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/catalog/catalog_search_path.hpp>
#include <iresearch/catalog/permissions.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/operator/date_trunc_operators.hpp>
#include <iresearch/common/types/date.hpp>
#include <iresearch/common/types/hash.hpp>
#include <iresearch/common/types/interval.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/client_context_state.hpp>
#include <iresearch/main/client_data.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/parser/parsed_data/create_job_info.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <utility>

#include "catalog/catalog.h"
#include "catalog/cluster.h"
#include "catalog/entry/job.h"
#include "pg/connection_context.h"
#include "query/config.h"
#include "runtime/runtime.h"

namespace sdb {
namespace {

constexpr int64_t kShortestMonthDays = 28;

bool IsNegative(const duckdb::interval_t& value) {
  return value.months < 0 || value.days < 0 || value.micros < 0;
}

absl::int128 ShortestLength(const duckdb::interval_t& value) {
  return (absl::int128{value.months} * kShortestMonthDays + value.days) *
           duckdb::Interval::MICROS_PER_DAY +
         value.micros;
}

duckdb::timestamp_t NextGridPoint(const duckdb::interval_t& every,
                                  const duckdb::interval_t& shift,
                                  int64_t after) {
  const auto shift_micros =
    duckdb::Interval::GetMicro(duckdb::interval_t{0, shift.days, shift.micros});
  const auto from = after - shift_micros;
  if (every.months == 0) {
    const auto width = duckdb::Interval::GetMicro(every);
    const auto origin =
      duckdb::DateTrunc::FromDays(duckdb::Date::FromDate(1969, 12, 29).days)
        .value;
    return duckdb::timestamp_t(
      origin + (duckdb::DateTrunc::FloorDiv(from - origin, width) + 1) * width +
      shift_micros);
  }
  const int64_t width = every.months;
  const int64_t origin =
    1970 * duckdb::Interval::MONTHS_PER_YEAR + shift.months;
  const auto from_month =
    duckdb::DateTrunc::MonthIndex(duckdb::timestamp_t(from));
  const auto month =
    origin +
    (duckdb::DateTrunc::FloorDiv(from_month - origin, width) + 1) * width;
  return duckdb::timestamp_t(duckdb::DateTrunc::MonthIndexStart(month).value +
                             shift_micros);
}

int64_t Jitter(duckdb::idx_t seed, duckdb::timestamp_t slot, int64_t spread) {
  if (spread == 0) {
    return 0;
  }
  const auto hash =
    duckdb::CombineHash(duckdb::Hash(seed), duckdb::Hash(slot.value));
  return static_cast<int64_t>(hash % static_cast<uint64_t>(spread)) -
         spread / 2;
}

duckdb::timestamp_t NextRun(const duckdb::JobSchedule& schedule,
                            duckdb::idx_t seed, duckdb::timestamp_t after) {
  const auto every = schedule.interval.GetValue<duckdb::interval_t>();
  const auto spread = duckdb::Interval::GetMicro(
    schedule.randomize.GetValue<duckdb::interval_t>());
  if (schedule.kind == duckdb::JobScheduleKind::AFTER) {
    const auto slot = duckdb::Interval::Add(after, every);
    return duckdb::timestamp_t(slot.value + Jitter(seed, slot, spread));
  }
  const auto shift = schedule.offset.GetValue<duckdb::interval_t>();
  auto slot = NextGridPoint(every, shift, after.value - spread / 2);
  if (slot.value + Jitter(seed, slot, spread) <= after.value) {
    slot = NextGridPoint(every, shift, slot.value);
  }
  return duckdb::timestamp_t(slot.value + Jitter(seed, slot, spread));
}

JobDefinition DefinitionOf(catalog::JobCatalogEntry& job) {
  return {.database_oid = job.ParentCatalog().GetOid(),
          .catalog = job.ParentCatalog().GetName(),
          .schema = job.schema_info,
          .name = job.name,
          .oid = job.oid,
          .owner = job.permissions.owner,
          .body = std::make_shared<
            const duckdb::vector<duckdb::unique_ptr<duckdb::SQLStatement>>>(
            duckdb::CreateJobInfo::CopyBody(job.Body()))};
}

size_t HistorySize() {
  return GetGlobalSetting(duckdb::DBConfig::GetConfig(
                            irs::DuckDBEngine::Instance().instance()),
                          "sdb_job_history_size")
    .GetValue<uint64_t>();
}

void ForAllJobs(
  const std::function<void(catalog::JobCatalogEntry&)>& callback) {
  auto& db = irs::DuckDBEngine::Instance().instance();
  for (const auto& database :
       catalog::SereneDBDatabases(duckdb::DatabaseManager::Get(db))) {
    catalog::ForEachJob(database->GetCatalog().Cast<catalog::BaseCatalog>(),
                        callback);
  }
}

bool Dropped(JobState& state) {
  absl::MutexLock lock{&state.mutex};
  return state.dropped;
}

duckdb::shared_ptr<duckdb::AttachedDatabase> DatabaseOf(duckdb::idx_t oid) {
  auto& db = irs::DuckDBEngine::Instance().instance();
  for (auto& database :
       catalog::SereneDBDatabases(duckdb::DatabaseManager::Get(db))) {
    if (database->oid == oid) {
      return std::move(database);
    }
  }
  return nullptr;
}

duckdb::ErrorData RunQuery(JobState& state, const JobDefinition& job,
                           duckdb::optional_ptr<duckdb::ClientContext> caller,
                           duckdb::shared_ptr<duckdb::ClientContext>& context) {
  const uint32_t depth =
    (caller ? ConnectionContext::Get(*caller).job_depth : 0) + 1;
  const uint32_t max_depth =
    caller ? GetIntSetting(*caller, "sdb_job_max_depth") : depth;
  if (depth > max_depth) {
    return ERROR_DATA(
      ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
      ERR_MSG("Max job depth limit of ", max_depth,
              " exceeded. Use \"SET sdb_job_max_depth TO x\" to "
              "increase the maximum job depth."));
  }
  const auto roles = catalog::RolesOf(nullptr);
  const auto user = roles->NameOf(job.owner);
  if (user.empty()) {
    return ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                      ERR_MSG("role with OID ", job.owner, " does not exist"));
  }
  duckdb::shared_ptr<duckdb::AttachedDatabase> temporary;
  {
    absl::MutexLock lock{&state.mutex};
    if (state.dropped) {
      return ERROR_DATA(ERR_CODE(ERRCODE_QUERY_CANCELED),
                        ERR_MSG("canceling statement due to user request"));
    }
    temporary = state.temporary;
  }
  const auto database =
    DatabaseOf(temporary ? state.session_database : job.database_oid);
  if (!database ||
      database->GetCatalog().Cast<catalog::SereneDBCatalog>().IsDropped()) {
    return ERROR_DATA(ERR_CODE(ERRCODE_QUERY_CANCELED),
                      ERR_MSG("canceling statement due to user request"));
  }
  const auto& database_name = database->GetName().GetIdentifierName();
  if (!temporary) {
    const auto in_database = roles->InDatabase(database_name);
    const auto owner = in_database ? in_database->Access(job.owner) : nullptr;
    bool accepting = false;
    bool connect = false;
    catalog::ReadEntry<duckdb::DatabaseEntry>(
      database_name, [&](const duckdb::DatabaseEntry& entry) {
        accepting = entry.AllowConnections();
        connect =
          owner && duckdb::Check<duckdb::AclMode::Connect>(*owner, entry);
      });
    if (!accepting) {
      return ERROR_DATA(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        ERR_MSG("database \"", database_name,
                                "\" is not currently accepting connections"));
    }
    if (!connect) {
      return ERROR_DATA(
        ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
        ERR_MSG("permission denied for database \"", database_name, "\""));
    }
  }
  SystemConnection connection{
    {.user = user,
     .role = job.owner,
     .database = database_name,
     .database_id = database->oid,
     .temporary = temporary},
    {.what = "job", .name = job.name.GetIdentifierName()}};
  ConnectionContext::Get(*connection.conn->context).job_depth = depth;
  context = connection.conn->context;
  if (!temporary && !job.schema->parent) {
    context->client_data->catalog_search_path->Set(
      {duckdb::CatalogSearchEntry{database->GetName(), job.schema->Name()}},
      duckdb::CatalogSetPathType::SET_DIRECTLY);
  }
  if (!state.session_path.empty()) {
    context->client_data->catalog_search_path->Set(
      state.session_path, duckdb::CatalogSetPathType::SET_DIRECTLY);
  }
  {
    absl::MutexLock lock{&state.mutex};
    state.contexts.emplace_back(context);
  }
  duckdb::QueryParameters parameters;
  parameters.caller_drives = true;
  auto body = duckdb::CreateJobInfo::CopyBody(*job.body);
  if (duckdb::CreateJobInfo::IsScript(body)) {
    duckdb::Parser parser{*context};
    try {
      parser.ParseQuery(duckdb::CreateJobInfo::BodyToString(body));
    } catch (const std::exception& e) {
      return duckdb::ErrorData{e};
    }
    body = std::move(parser.statements);
  }
  size_t statement_number = 0;
  for (auto& peel : body) {
    ++statement_number;
    duckdb::vector<duckdb::unique_ptr<duckdb::SQLStatement>> statements;
    statements.push_back(std::move(peel));
    try {
      context->PreprocessStatements(statements);
    } catch (const std::exception& e) {
      return duckdb::ErrorData{e};
    }
    for (auto& statement : statements) {
      if (Dropped(state)) {
        return ERROR_DATA(ERR_CODE(ERRCODE_QUERY_CANCELED),
                          ERR_MSG("canceling statement due to user request"));
      }
      auto result = context->Query(std::move(statement), parameters);
      if (result->HasError()) {
        auto error = result->GetErrorObject();
        error.AddContext(absl::StrCat("job \"", job.name.GetIdentifierName(),
                                      "\" statement ", statement_number));
        return error;
      }
      if (Dropped(state)) {
        return {};
      }
      SDB_PARK_ONCE_ON_FAILURE("pause_job_after_statement");
    }
  }
  return {};
}

}  // namespace

void VerifySchedule(const duckdb::JobSchedule& schedule) {
  auto every = schedule.interval.GetValue<duckdb::interval_t>();
  auto shift = schedule.offset.GetValue<duckdb::interval_t>();
  if (IsNegative(every) || every == duckdb::interval_t()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("job schedule interval must be positive, got ",
                            schedule.interval.ToString()));
  }
  if (IsNegative(shift)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("job schedule offset must not be negative, got ",
                            schedule.offset.ToString()));
  }
  if (schedule.kind == duckdb::JobScheduleKind::EVERY && every.months != 0 &&
      (every.days != 0 || every.micros != 0)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("EVERY interval cannot mix months with days or time, got ",
              schedule.interval.ToString()));
  }
  const auto shortest = ShortestLength(every);
  if ((every.months == 0 && shift.months != 0) ||
      ShortestLength(shift) >= shortest) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("job schedule offset ", schedule.offset.ToString(),
                            " must be shorter than the interval ",
                            schedule.interval.ToString()));
  }
  const auto spread = schedule.randomize.GetValue<duckdb::interval_t>();
  if (IsNegative(spread) || duckdb::Interval::GetMicro(spread) >= shortest) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("job schedule RANDOMIZE FOR ", schedule.randomize.ToString(),
              " must not be negative and must be shorter than "
              "the interval ",
              schedule.interval.ToString()));
  }
  NextRun(schedule, 0, duckdb::Timestamp::GetCurrentTimestamp());
}

JobScheduler::JobScheduler(Runtime& runtime) : _runtime{runtime} {
  gInstance = this;
  try {
    Start();
  } catch (...) {
    Stop();
    throw;
  }
}

JobScheduler::~JobScheduler() { Stop(); }

void JobScheduler::Start() {
  ForAllJobs([&](catalog::JobCatalogEntry& job) { Schedule(job); });
  SDB_IF_FAILURE("jobs_start_throws") {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("intentional debug error"));
  }
}

void JobScheduler::Schedule(catalog::JobCatalogEntry& job) {
  auto definition = DefinitionOf(job);
  const auto now = duckdb::Timestamp::GetCurrentTimestamp();
  const auto& state = job.State();
  absl::MutexLock lock{&state->mutex};
  auto& status = state->status;
  const bool unchanged =
    status.schedule == job.Schedule() && status.suspended == job.Suspended();
  state->definition = std::move(definition);
  status.schedule = job.Schedule();
  status.suspended = job.Suspended();
  if (unchanged) {
    return;
  }
  const auto timer = ++state->timer;
  status.next_run = NextRun(status.schedule, state->definition.oid, now);
  if (status.suspended) {
    return;
  }
  Arm(state, timer);
}

void JobScheduler::Arm(const std::shared_ptr<JobState>& state, uint64_t timer) {
  const auto wait = absl::ToChronoNanoseconds(
    absl::FromUnixMicros(state->status.next_run.value) - absl::Now());
  _runs.Add();
  _runtime.Delay(wait).Detach(_runtime.Background(), [this, state, timer] {
    if (!_runtime.IsStopping()) {
      Run(state, timer);
    }
    _runs.Done();
  });
}

void JobScheduler::Run(std::shared_ptr<JobState> state, uint64_t timer) {
  SDB_PARK_ONCE_ON_FAILURE("pause_job_before_run");
  JobDefinition job;
  bool concurrent = false;
  {
    absl::MutexLock lock{&state->mutex};
    if (state->dropped || state->timer != timer) {
      return;
    }
    auto& status = state->status;
    concurrent = status.schedule.concurrent;
    const auto now = duckdb::Timestamp::GetCurrentTimestamp();
    const bool busy = !concurrent && status.running > 0;
    if (busy || now < status.next_run) {
      if (busy) {
        status.next_run = NextRun(status.schedule, state->definition.oid, now);
      }
      Arm(state, timer);
      return;
    }
    ++status.running;
    _runs.Add();
    job = state->definition;
    if (concurrent) {
      status.next_run = NextRun(status.schedule, job.oid, now);
      Arm(state, timer);
    }
  }
  RunBody(state, std::move(job), nullptr, concurrent ? 0 : timer);
  SDB_PARK_ONCE_ON_FAILURE("pause_job_after_run");
}

void JobScheduler::Execute(duckdb::ClientContext& caller,
                           catalog::JobCatalogEntry& job) {
  auto definition = DefinitionOf(job);
  const auto& state = job.State();
  {
    absl::MutexLock lock{&state->mutex};
    if (state->status.running > 0 && !state->status.schedule.concurrent) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_OBJECT_IN_USE),
        ERR_MSG("Job ", duckdb::SQLQuotedIdentifier::ToString(definition.name),
                " is already running"));
    }
    ++state->status.running;
    _runs.Add();
  }
  auto error = RunBody(state, std::move(definition), caller, 0);
  if (error.HasError()) {
    error.Throw();
  }
}

duckdb::ErrorData JobScheduler::RunBody(
  std::shared_ptr<JobState> state, JobDefinition job,
  duckdb::optional_ptr<duckdb::ClientContext> caller, uint64_t timer) {
  JobRunRecord run{
    .database_oid = job.database_oid,
    .job_oid = job.oid,
    .catalog = job.catalog,
    .schema = job.schema->Name(),
    .name = job.name,
    .manual = static_cast<bool>(caller),
    .start = duckdb::Timestamp::GetCurrentTimestamp(),
    .finish = {},
    .success = false,
    .error = {},
  };
  duckdb::shared_ptr<duckdb::ClientContext> context;
  absl::Cleanup finish = [&] {
    absl::MutexLock lock{&state->mutex};
    std::erase(state->contexts, context);
    auto& status = state->status;
    if (state->timer != 0 && !status.schedule.concurrent) {
      status.next_run = NextRun(status.schedule, job.oid, run.finish);
    }
    ++status.run_count;
    status.failure_count += !run.success;
    status.last_run = run;
    --status.running;
    if (timer != 0 && !state->dropped && state->timer == timer) {
      Arm(state, timer);
    }
    _runs.Done();
  };
  auto error = RunQuery(*state, job, caller, context);
  run.finish = duckdb::Timestamp::GetCurrentTimestamp();
  run.success = !error.HasError();
  if (!run.success) {
    run.error = error.RawMessage();
  }
  const auto size = HistorySize();
  absl::MutexLock lock{&_mutex};
  _history.emplace_back(run);
  TrimHistory(size);
  return error;
}

std::vector<JobRunRecord> JobScheduler::GetHistory() {
  const auto size = HistorySize();
  absl::MutexLock lock{&_mutex};
  TrimHistory(size);
  return {_history.begin(), _history.end()};
}

void JobScheduler::TrimHistory(size_t size) {
  while (_history.size() > size) {
    _history.pop_front();
  }
}

void JobScheduler::Stop() noexcept {
  _runtime.RequestStop();
  ForAllJobs([](catalog::JobCatalogEntry& job) { job.OnDrop(); });
  _runs.Done();
  _runs.Wait();
  gInstance = nullptr;
}

}  // namespace sdb
