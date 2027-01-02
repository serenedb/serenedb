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

#include "server/app/job_scheduler.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/hash/stable_hash.h>
#include <absl/numeric/int128.h>
#include <absl/strings/str_cat.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>

#include <optional>
#include <utility>
#include <variant>

#include "iresearch/parallel/interrupt_listeners.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parallel/task_scheduler_token.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/types/date.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/login.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/search_path.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/view.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/parser/statement/reindex.hpp"
#include "server/session/connection.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/settings.hpp"

namespace sdb {
namespace {

constexpr int64_t kShortestMonthDays = 28;

class CallerScope final : public duckdb::InterruptListener {
 public:
  CallerScope(duckdb::ClientContext& context,
              const duckdb::ClientContext& caller)
    : _context{context}, _caller{caller.GetSchedulerAccount()} {
    ConnectionContext::Get(_context).caller_deadline = caller.Deadline();
    _caller->interrupts.Listen(*this);
  }
  ~CallerScope() { _caller->interrupts.Unlisten(*this); }
  CallerScope(const CallerScope&) = delete;
  CallerScope& operator=(const CallerScope&) = delete;

  void Interrupted() noexcept final { _context.Terminate(); }

 private:
  duckdb::ClientContext& _context;
  const std::shared_ptr<duckdb::SchedulerAccount> _caller;
};

[[noreturn]] void ThrowInterrupted() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_QUERY_CANCELED),
                  ERR_MSG(irs::pg::kCanceledByUser));
}

bool IsNegative(const duckdb::interval_t& value) {
  return value.months < 0 || value.days < 0 || value.micros < 0;
}

absl::int128 ShortestLength(const duckdb::interval_t& value) {
  return (absl::int128{value.months} * kShortestMonthDays + value.days) *
           duckdb::Interval::MICROS_PER_DAY +
         value.micros;
}

bool Same(const duckdb::interval_t& a, const duckdb::interval_t& b) {
  return a.months == b.months && a.days == b.days && a.micros == b.micros;
}

bool Same(const catalog::JobSchedule& a, const catalog::JobSchedule& b) {
  return a.kind == b.kind && a.concurrent == b.concurrent &&
         Same(a.interval, b.interval) && Same(a.offset, b.offset) &&
         Same(a.randomize, b.randomize);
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

int64_t Jitter(catalog::Oid seed, duckdb::timestamp_t slot, int64_t spread) {
  if (spread == 0) {
    return 0;
  }
  const auto hash = absl::StableHash(seed, slot.value);
  return static_cast<int64_t>(hash % static_cast<uint64_t>(spread)) -
         spread / 2;
}

duckdb::timestamp_t NextRun(const catalog::JobSchedule& schedule,
                            catalog::Oid seed, duckdb::timestamp_t after) {
  const auto spread = duckdb::Interval::GetMicro(schedule.randomize);
  if (schedule.kind == duckdb::JobScheduleKind::AFTER) {
    const auto slot = duckdb::Interval::Add(after, schedule.interval);
    return duckdb::timestamp_t(slot.value + Jitter(seed, slot, spread));
  }
  auto slot =
    NextGridPoint(schedule.interval, schedule.offset, after.value - spread / 2);
  if (slot.value + Jitter(seed, slot, spread) <= after.value) {
    slot = NextGridPoint(schedule.interval, schedule.offset, slot.value);
  }
  return duckdb::timestamp_t(slot.value + Jitter(seed, slot, spread));
}

size_t HistorySize() {
  return duckdb::Settings::Get<duckdb::SdbJobHistorySizeSetting>(
    irs::Runtime::Get().Config());
}

std::vector<std::shared_ptr<JobState>> JobsIn(
  const catalog::CatalogVersion& version) {
  std::vector<std::shared_ptr<JobState>> jobs;
  version.ForEach([&](const catalog::ObjectPtr& object) {
    if (object->header.kind == catalog::Kind::Job && object->running) {
      jobs.push_back(std::static_pointer_cast<JobState>(object->running));
    }
  });
  return jobs;
}

void RequireConnect(const catalog::VersionPtr& stored,
                    const catalog::RoleAccess& role,
                    const catalog::Object& database) {
  const auto& name = database.header.name;
  if (!database.As<catalog::DatabaseDefinition>().allow_connections) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                    ERR_MSG("database \"", name,
                            "\" is not currently accepting connections"));
  }
  const catalog::CatalogView view{stored, stored, stored};
  if (!Check(view, role, database, catalog::AclMode::Connect)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    ERR_MSG("permission denied for database \"", name, "\""));
  }
}

}  // namespace

void VerifySchedule(const catalog::JobSchedule& schedule) {
  const auto& every = schedule.interval;
  const auto& shift = schedule.offset;
  const auto text = [](const duckdb::interval_t& value) {
    return duckdb::Value::INTERVAL(value).ToString();
  };
  if (IsNegative(every) || every == duckdb::interval_t()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("job schedule interval must be positive, got ", text(every)));
  }
  if (IsNegative(shift)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("job schedule offset must not be negative, got ", text(shift)));
  }
  if (schedule.kind == duckdb::JobScheduleKind::EVERY && every.months != 0 &&
      (every.days != 0 || every.micros != 0)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("EVERY interval cannot mix months with days or time, got ",
              text(every)));
  }
  const auto shortest = ShortestLength(every);
  if ((every.months == 0 && shift.months != 0) ||
      ShortestLength(shift) >= shortest) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("job schedule offset ", text(shift),
              " must be shorter than the interval ", text(every)));
  }
  const auto& spread = schedule.randomize;
  if (IsNegative(spread) || duckdb::Interval::GetMicro(spread) >= shortest) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("job schedule RANDOMIZE FOR ", text(spread),
              " must not be negative and must be shorter than the interval ",
              text(every)));
  }
  NextRun(schedule, 0, duckdb::Timestamp::GetCurrentTimestamp());
}

struct JobState::Work {
  std::shared_ptr<const catalog::JobDefinition> definition;
  catalog::VersionPtr stored;
  std::optional<duckdb::QualifiedName> index;
  JobRunRecord run;
  catalog::Oid owner = 0;
};

catalog::VersionPtr JobState::Newest() const {
  auto& transactions = catalog::Transactions::Get();
  if (!catalog::IsSession(_job)) {
    return transactions.Published();
  }
  const auto session = _session.lock();
  return session ? session->chain.Latest(transactions.SharedWalks()) : nullptr;
}

JobState::Work JobState::WorkOf(const catalog::CatalogVersion& version,
                                const catalog::Object& job) const {
  Work work{
    .definition =
      std::static_pointer_cast<const catalog::JobDefinition>(job.definition),
    .run = {.job_oid = job.header.oid, .name = job.header.name},
    .owner = job.header.owner,
  };
  const auto& schema = version.Find(job.header.parent);
  const auto& place = version.Find(schema->header.parent);
  const auto& holder = place ? place : schema;
  work.run.schema = schema->header.name;
  work.run.place = holder->header.name;
  work.run.place_oid = holder->header.oid;
  if (const auto* index = std::get_if<catalog::Oid>(&work.definition->work)) {
    const auto& object = *version.Find(*index);
    work.owner = version.OwnerOf(object);
    auto& name = work.index.emplace(duckdb::Identifier{object.header.name});
    name.temporary = catalog::IsSession(*index);
    if (place) {
      name.place = duckdb::Identifier{place->header.name};
      name.schema =
        duckdb::Identifier{version.Find(version.SchemaOf(object))->header.name};
    }
  }
  return work;
}

JobStatus JobState::Status() const {
  absl::MutexLock lock{_mutex};
  return _status;
}

bool JobState::Ended() const {
  absl::MutexLock lock{_mutex};
  return _ended;
}

void JobState::End() noexcept {
  absl::MutexLock lock{_mutex};
  _ended = true;
  _status.scheduled = false;
  for (const auto& run : _runs) {
    run->Terminate();
  }
}

void JobState::AwaitRuns() {
  absl::MutexLock lock{_mutex};
  const auto idle = [this] {
    _mutex.AssertHeld();
    return _status.running == 0;
  };
  duckdb::TaskScheduler::Await(_mutex, idle);
}

void JobState::Arm() {
  JobScheduler::Instance()->Arm(shared_from_this(), _timer, _status.next_run);
}

void JobState::Changed() {
  if (!JobScheduler::Instance()) {
    return;
  }
  absl::MutexLock lock{_mutex};
  const auto version = Newest();
  if (_ended || !version) {
    return;
  }
  const auto& job = version->Find(_job);
  if (!job) {
    return;
  }
  const auto& definition = job->As<catalog::JobDefinition>();
  if (_timer != 0 && _suspended == definition.suspended &&
      Same(_schedule, definition.schedule)) {
    return;
  }
  _schedule = definition.schedule;
  _suspended = definition.suspended;
  ++_timer;
  _status.scheduled = !_suspended;
  _status.next_run =
    NextRun(_schedule, _job, duckdb::Timestamp::GetCurrentTimestamp());
  if (_status.scheduled) {
    Arm();
  }
}

bool JobState::IsCurrent(uint64_t timer) const {
  absl::MutexLock lock{_mutex};
  return !_ended && _timer == timer;
}

void JobState::Fire(uint64_t timer) {
  if (!IsCurrent(timer)) {
    return;
  }
  SDB_PARK_ONCE_ON_FAILURE("pause_job_before_run");
  Work work;
  bool concurrent = false;
  {
    absl::MutexLock lock{_mutex};
    if (_ended || _timer != timer) {
      return;
    }
    concurrent = _schedule.concurrent;
    const auto now = duckdb::Timestamp::GetCurrentTimestamp();
    const bool busy = !concurrent && _status.running > 0;
    if (busy || now < _status.next_run) {
      if (busy) {
        _status.next_run = NextRun(_schedule, _job, now);
      }
      Arm();
      return;
    }
    const auto version = Newest();
    if (!version) {
      return;
    }
    const auto& job = version->Find(_job);
    if (!job) {
      return;
    }
    work = WorkOf(*version, *job);
    work.stored = catalog::IsSession(_job)
                    ? catalog::Transactions::Get().Published()
                    : version;
    ++_status.running;
    JobScheduler::Instance()->RunStarted();
    if (concurrent) {
      _status.next_run = NextRun(_schedule, _job, now);
      Arm();
    }
  }
  Run(std::move(work), nullptr, concurrent ? 0 : timer);
  SDB_PARK_ONCE_ON_FAILURE("pause_job_after_run");
}

void JobState::Execute(duckdb::ClientContext& caller,
                       const catalog::Object& job) {
  auto work =
    WorkOf(ConnectionContext::Get(caller).View().VersionOf(_job), job);
  work.stored = catalog::Transactions::Get().Published();
  {
    absl::MutexLock lock{_mutex};
    if (_status.running > 0 && !work.definition->schedule.concurrent) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_OBJECT_IN_USE),
        ERR_MSG("Job ", duckdb::SQLQuotedIdentifier::ToString(work.run.name),
                " is already running"));
    }
    ++_status.running;
    JobScheduler::Instance()->RunStarted();
  }
  if (auto error = Run(std::move(work), &caller, 0); error.errcode) {
    irs::ThrowSqlError(std::move(error));
  }
}

irs::pg::SqlErrorData JobState::Run(Work work, duckdb::ClientContext* caller,
                                    uint64_t timer) {
  SDB_PARK_ONCE_ON_FAILURE("pause_job_started");
  auto& run = work.run;
  run.manual = static_cast<bool>(caller);
  run.start = duckdb::Timestamp::GetCurrentTimestamp();
  irs::pg::SqlErrorData error;
  try {
    RunWork(work, caller);
  } catch (const std::exception& ex) {
    error = irs::pg::ToSqlError(ex);
  }
  run.finish = duckdb::Timestamp::GetCurrentTimestamp();
  run.success = !error.errcode;
  if (!run.success) {
    run.error = error.errmsg;
  }
  auto& scheduler = *JobScheduler::Instance();
  scheduler.AddToHistory(run);
  {
    absl::MutexLock lock{_mutex};
    if (_timer != 0 && !_schedule.concurrent) {
      _status.next_run = NextRun(_schedule, _job, run.finish);
    }
    ++_status.run_count;
    _status.failure_count += !run.success;
    _status.last_run = std::move(run);
    --_status.running;
    if (timer != 0 && !_ended && _timer == timer) {
      Arm();
    }
  }
  scheduler.RunEnded();
  return error;
}

catalog::Login JobState::LoginOf(const Work& work) const {
  const auto& definition = *work.definition;
  const auto& stored = work.stored;
  if (!stored->Roles().Find(work.owner)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
                    ERR_MSG("role with OID ", work.owner, " does not exist"));
  }
  catalog::Login login{
    .role = work.owner,
    .database = _login,
    .path = std::make_shared<const catalog::SearchPath>(
      catalog::ParseSearchPath(definition.search_path)),
  };
  const auto& place = stored->Find(definition.place);
  const bool in_database =
    place && place->header.kind == catalog::Kind::Database;
  if (catalog::IsSession(_job)) {
    login.objects = _session.lock();
    if (!login.objects) {
      ThrowInterrupted();
    }
    if (in_database && definition.place != _login) {
      RequireConnect(stored, *stored->Roles().Find(work.owner, _login), *place);
    }
  } else {
    const auto& database =
      in_database ? place : stored->Find(work.run.place_oid);
    if (!database) {
      ThrowInterrupted();
    }
    login.database = database->header.oid;
    RequireConnect(stored, *stored->Roles().Find(work.owner, login.database),
                   *database);
  }
  return login;
}

void JobState::RunWork(Work& work, duckdb::ClientContext* caller) {
  uint32_t depth = 1;
  if (caller) {
    depth += ConnectionContext::Get(*caller).job_depth;
    const auto max_depth =
      duckdb::Settings::Get<duckdb::SdbJobMaxDepthSetting>(*caller);
    if (depth > max_depth) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_STATEMENT_TOO_COMPLEX),
        ERR_MSG("Max job depth limit of ", max_depth,
                " exceeded. Use \"SET sdb_job_max_depth TO x\" to increase the "
                "maximum job depth."));
    }
  }
  const auto& definition = *work.definition;
  auto login = LoginOf(work);
  work.stored.reset();
  const auto run = std::make_shared<network::CancelToken>();
  {
    absl::MutexLock lock{_mutex};
    if (_ended) {
      ThrowInterrupted();
    }
    _runs.push_back(run);
  }
  const absl::Cleanup leave = [&] {
    absl::MutexLock lock{_mutex};
    std::erase(_runs, run);
  };
  auto* registry = JobScheduler::Instance()->GetCancelRegistry();
  const auto key = registry ? registry->Register(run) : 0;
  const absl::Cleanup unregister = [&] {
    if (key != 0) {
      registry->Unregister(key);
    }
  };
  login.process = network::ProcessOf(key);
  const duckdb::Connection connection{SessionIdentity{
    .login = login,
    .cancel_registry = registry,
    .work = absl::StrCat("job \"", work.run.name, "\""),
  }};
  auto& context = ConnectionContext::Get(*connection.context);
  run->Enter(context);
  const absl::Cleanup end = [&] { run->End(); };
  std::optional<CallerScope> of_caller;
  if (caller) {
    of_caller.emplace(context, *caller);
  }
  const duckdb::TaskScheduler::InterruptScope interrupts{
    context.GetSchedulerAccount()};
  context.job_depth = depth;
  context.ApplyLoginSettings();
  if (work.index) {
    context.WorkForServer();
  }
  context.Session().Use({
    .place = definition.place != 0 ? definition.place : login.database,
    .path = login.path,
  });
  duckdb::QueryParameters parameters;
  parameters.caller_drives = true;
  if (work.index) {
    auto reindex = std::make_unique<duckdb::ReindexStatement>(
      duckdb::ReindexScope::INDEX, *work.index);
    reindex->reference.oid = std::get<catalog::Oid>(definition.work);
    context.Query(std::move(reindex), parameters)->ThrowIfError();
    return;
  }
  context.SetSetting(duckdb::IntegerDivisionSetting::Name,
                     duckdb::Value::BOOLEAN(definition.integer_division));
  duckdb::Parser parser{context};
  parser.ParseQuery(std::get<std::string>(definition.work));
  for (auto& statement : parser.statements) {
    context.Query(std::move(statement), parameters)->ThrowIfError();
    if (Ended()) {
      return;
    }
    SDB_PARK_ONCE_ON_FAILURE("pause_job_after_statement");
  }
}

JobScheduler::JobScheduler(irs::AsyncRuntime& runtime,
                           network::CancelRegistry* cancel)
  : _runtime{runtime}, _cancel{cancel} {
  gInstance = this;
  absl::Cleanup stop = [this] { Stop(); };
  for (const auto& job : JobsIn(*catalog::Transactions::Get().Published())) {
    job->Start();
  }
  SDB_IF_FAILURE("jobs_start_throws") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  std::move(stop).Cancel();
}

JobScheduler::~JobScheduler() { Stop(); }

void JobScheduler::Arm(std::shared_ptr<JobState> job, uint64_t timer,
                       duckdb::timestamp_t at) {
  const auto wait =
    absl::ToChronoNanoseconds(absl::FromUnixMicros(at.value) - absl::Now());
  _runs.Add();
  _runtime.Delay(wait).Detach(_runtime.Background(),
                              [this, job = std::move(job), timer] {
                                if (!_runtime.IsStopping()) {
                                  job->Fire(timer);
                                }
                                _runs.Done();
                              });
}

void JobScheduler::AddToHistory(const JobRunRecord& run) {
  _history.Add(run, HistorySize());
}

std::vector<JobRunRecord> JobScheduler::GetHistory() {
  return _history.Get(HistorySize());
}

void JobScheduler::Stop() noexcept {
  _runtime.RequestStop();
  for (const auto& job : JobsIn(*catalog::Transactions::Get().Published())) {
    job->End();
  }
  _runs.Done();
  _runs.Wait();
  gInstance = nullptr;
}

std::shared_ptr<catalog::Running> MakeJob(duckdb::ClientContext* context,
                                          catalog::Oid job) {
  if (!catalog::IsSession(job)) {
    return std::make_shared<JobState>(job, 0,
                                      std::weak_ptr<catalog::SessionObjects>{});
  }
  const auto& session = ConnectionContext::Get(*context).Session();
  return std::make_shared<JobState>(job, session.LoggedIn().database,
                                    session.Objects());
}

void EndJobs(const catalog::SessionObjects& session) noexcept {
  const auto jobs =
    JobsIn(*session.chain.Latest(catalog::Transactions::Get().SharedWalks()));
  for (const auto& job : jobs) {
    job->End();
  }
  for (const auto& job : jobs) {
    job->AwaitRuns();
  }
}

}  // namespace sdb
