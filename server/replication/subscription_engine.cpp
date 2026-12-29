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

#include "server/replication/subscription_engine.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/time/time.h>

#include <algorithm>
#include <utility>
#include <vector>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/log/log.hpp"
#include "server/app/async_runtime.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/transactions.hpp"
#include "server/catalog/view.hpp"
#include "server/replication/settings.hpp"
#include "server/session/connection.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::replication {
namespace {

constexpr auto kTransientRetry = std::chrono::milliseconds{50};
constexpr uint32_t kMaxTransientDoublings = 7;

std::vector<std::shared_ptr<SubscriptionState>> Subscriptions() {
  std::vector<std::shared_ptr<SubscriptionState>> subscriptions;
  catalog::Transactions::Get().Published()->ForEach(
    [&](const catalog::ObjectPtr& object) {
      if (object->header.kind == catalog::Kind::Subscription) {
        subscriptions.push_back(
          std::static_pointer_cast<SubscriptionState>(object->running));
      }
    });
  return subscriptions;
}

}  // namespace

void SubscriptionStats::Add(const ConflictCounters& conflicts) noexcept {
  insert_exists += conflicts.insert_exists.load(std::memory_order_relaxed);
  update_exists += conflicts.update_exists.load(std::memory_order_relaxed);
  update_missing += conflicts.update_missing.load(std::memory_order_relaxed);
  delete_missing += conflicts.delete_missing.load(std::memory_order_relaxed);
  multiple_unique_conflicts +=
    conflicts.multiple_unique_conflicts.load(std::memory_order_relaxed);
}

std::optional<SubscriptionState::Current> SubscriptionState::Enabled() const {
  auto stored = catalog::Transactions::Get().Published();
  auto object = stored->Find(_subscription);
  if (!object) {
    return std::nullopt;
  }
  auto progress = Newest();
  if (!progress.enabled) {
    return std::nullopt;
  }
  return Current{std::move(stored), std::move(object), std::move(progress)};
}

SubscriptionState::Configuration SubscriptionState::ConfigurationOf(
  const Current& current) {
  const auto& header = current.object->header;
  const auto& owner = current.stored->Find(header.owner);
  const auto* rights = current.stored->Roles().Find(header.owner);
  return {
    .definition = current.object->definition,
    .name = header.name,
    .owner_name = owner ? owner->header.name : std::string{},
    .owner = header.owner,
    .superuser = rights && rights->superuser,
    .skip = current.progress.skip,
  };
}

ReplicationTarget SubscriptionState::TargetOf(
  const Current& current, const Configuration& configuration) {
  const auto& definition =
    current.object->As<catalog::SubscriptionDefinition>();
  auto publisher = PublisherOf(*current.stored, *current.object);
  ReplicationTarget target{
    .subscription = current.object->header.oid,
    .database = current.object->header.parent,
    .owner = configuration.owner,
    .name = configuration.name,
    .owner_name = configuration.owner_name,
    .connection = std::move(publisher.connection),
    .publications = definition.publications,
    .slot_name = definition.slot,
    .origin = definition.origin,
    .binary = definition.binary,
    .streaming =
      definition.streaming != catalog::SubscriptionDefinition::Streaming::Off,
    .disable_on_error = definition.disable_on_error,
    .run_as_owner = definition.run_as_owner,
    .require_password = publisher.require_password,
    .start_lsn = current.progress.position,
    .skip_lsn = configuration.skip,
  };
  target.tables.reserve(definition.tables.size());
  for (const auto& table : definition.tables) {
    const auto* known = current.progress.Find(table);
    target.tables.push_back(known ? *known
                                  : catalog::TableProgress{.table = table});
  }
  return target;
}

std::optional<WorkerStatus> SubscriptionState::Worker() const {
  absl::MutexLock lock{_run_mutex};
  if (!_client || !_client->Connected()) {
    return std::nullopt;
  }
  return WorkerStatus{
    .received_lsn = _client->ReceivedLsn(),
    .flushed_lsn = _client->FlushedLsn(),
    .last_send_time = _client->LastSendTime(),
    .last_receipt_time = _client->LastReceiptTime(),
    .latest_end_time = _client->LatestEndTime(),
  };
}

SubscriptionStats SubscriptionState::Stats() const {
  absl::MutexLock lock{_run_mutex};
  auto stats = _stats;
  if (_client) {
    stats.Add(_client->Conflicts());
  }
  return stats;
}

std::optional<SubscriptionError> SubscriptionState::LastError() const {
  absl::MutexLock lock{_run_mutex};
  return _last_error;
}

void SubscriptionState::ResetStats() {
  absl::MutexLock lock{_run_mutex};
  _last_error.reset();
  _stats = {.stats_reset = duckdb::Timestamp::GetCurrentTimestamp().value};
  if (_client) {
    _client->ResetConflicts();
  }
}

bool SubscriptionState::IsRunning() const {
  absl::MutexLock lock{_run_mutex};
  return _client && !_stopping;
}

void SubscriptionState::Stop() {
  _stopping = true;
  if (_client) {
    _client->StopClient();
  }
}

void SubscriptionState::Pause() noexcept {
  absl::MutexLock lock{_run_mutex};
  _paused = true;
  Stop();
}

void SubscriptionState::Resume() {
  {
    absl::MutexLock lock{_run_mutex};
    _paused = false;
  }
  Changed();
}

void SubscriptionState::Skipped() noexcept {
  absl::MutexLock lock{_run_mutex};
  if (_configuration) {
    _configuration->skip = 0;
  }
}

void SubscriptionState::Changed() {
  auto* engine = SubscriptionEngine::Instance();
  if (!engine) {
    return;
  }
  absl::MutexLock lock{_run_mutex};
  const auto current = Enabled();
  if (_paused || !current) {
    Stop();
    return;
  }
  if (!_supervised) {
    _supervised = true;
    _stopping = false;
    engine->Launch(shared_from_this());
    return;
  }
  if (!std::exchange(_stopping, false)) {
    if (_configuration && *_configuration == ConfigurationOf(*current)) {
      return;
    }
    if (_client) {
      _client->StopClient();
    }
  }
  _last_error.reset();
  _restart = true;
}

void SubscriptionState::Disable(std::string_view name) {
  const auto stored = catalog::Transactions::Get().Published();
  const auto& subscription = stored->Find(_subscription);
  if (!subscription) {
    return;
  }
  const duckdb::Connection connection{SessionIdentity{
    .login = LoginAs(catalog::kBootstrapRole, subscription->header.parent),
    .work = absl::StrCat("disabling subscription \"", name, "\""),
  }};
  auto& context = *connection.context;
  context.RunFunctionInTransaction([&] {
    if (const auto& own = context.View().Find(_subscription)) {
      context.Transaction().Advance(
        *own, {.enabled = catalog::ProgressSwap<bool>{.expected = true,
                                                      .value = false}});
    }
  });
}

bool SubscriptionState::Backoff(std::chrono::milliseconds delay) {
  duckdb::TaskScheduler::BlockingScope blocking;
  absl::MutexLock lock{_run_mutex};
  const auto woken = [this] {
    _run_mutex.AssertHeld();
    return _stopping || _restart;
  };
  _run_mutex.AwaitWithTimeout(absl::Condition{&woken}, absl::FromChrono(delay));
  return !_stopping;
}

void SubscriptionState::Supervise() {
  for (;;) {
    Serve();
    absl::MutexLock lock{_run_mutex};
    _configuration.reset();
    if (_stopping || !_restart) {
      _supervised = false;
      return;
    }
  }
}

void SubscriptionState::Serve() {
  auto name = absl::StrCat(_subscription);
  for (;;) {
    {
      absl::MutexLock lock{_run_mutex};
      if (_stopping) {
        return;
      }
      _restart = false;
    }
    std::unique_ptr<PgReplicationClient> client;
    try {
      const auto current = Enabled();
      if (!current) {
        return;
      }
      auto configuration = ConfigurationOf(*current);
      name = configuration.name;
      client = std::make_unique<PgReplicationClient>(
        TargetOf(*current, configuration), *this);
      absl::MutexLock lock{_run_mutex};
      if (_stopping) {
        return;
      }
      if (_restart) {
        continue;
      }
      _client = client.get();
      _configuration = std::move(configuration);
    } catch (const std::exception& ex) {
      SDB_WARN(REPLICATION, "subscription '", name,
               "' cannot start: ", duckdb::ErrorData{ex}.RawMessage());
      client.reset();
    }
    if (!client) {
      if (!Backoff(
            std::chrono::milliseconds{WalRetrieveRetryIntervalMillis()})) {
        return;
      }
      continue;
    }
    try {
      client->RunClient();
    } catch (const std::exception& ex) {
      SDB_WARN(REPLICATION, "subscription '", name,
               "' failed: ", duckdb::ErrorData{ex}.RawMessage());
    }
    const auto disable = [&] {
      try {
        Disable(name);
      } catch (const std::exception& ex) {
        SDB_WARN(REPLICATION, "subscription '", name,
                 "' disable failed: ", duckdb::ErrorData{ex}.RawMessage());
      }
    };
    bool restart = false;
    bool stopping = false;
    std::chrono::milliseconds delay{WalRetrieveRetryIntervalMillis()};
    {
      absl::MutexLock lock{_run_mutex};
      _stats.Add(client->Conflicts());
      _client = nullptr;
      restart = _restart;
      stopping = _stopping;
      const bool failed = (!restart && !stopping) || client->DisableRequested();
      if (const auto& error = client->LastError();
          failed && !client->Transient() && !error.errmsg.empty()) {
        _last_error = {
          .schema = error.schema,
          .table = error.table,
          .message = error.errmsg,
          .errcode = error.errcode,
          .time = duckdb::Timestamp::GetCurrentTimestamp().value,
        };
      }
      if (failed && client->Connected()) {
        if (client->SyncFailed()) {
          ++_stats.sync_error_count;
        } else if (client->Streaming() && !client->Transient()) {
          ++_stats.apply_error_count;
        }
      }
      if (client->Transient()) {
        _transient_failures =
          std::min(_transient_failures + 1, kMaxTransientDoublings);
        delay = kTransientRetry * (1u << _transient_failures);
      } else {
        _transient_failures = 0;
      }
    }
    if (client->DisableRequested()) {
      SDB_WARN(REPLICATION, "subscription \"", name,
               "\" has been disabled because of an error");
      disable();
      return;
    }
    if (stopping) {
      return;
    }
    SDB_IF_FAILURE("subscription_disable_after_failed_start") {
      if (client->Connected() && !client->Streaming()) {
        disable();
        return;
      }
    }
    client.reset();
    if (restart) {
      SDB_INFO(REPLICATION, "subscription '", name,
               "' restarting with updated configuration");
      continue;
    }
    if (!Backoff(delay)) {
      return;
    }
  }
}

SubscriptionEngine::SubscriptionEngine() {
  gInstance = this;
  absl::Cleanup stop = [this] { Stop(); };
  size_t enabled = 0;
  for (const auto& subscription : Subscriptions()) {
    enabled += subscription->Newest().enabled ? 1 : 0;
    subscription->Start();
  }
  SDB_INFO(REPLICATION, "subscription engine started (", enabled,
           " enabled subscriber(s))");
  SDB_IF_FAILURE("subscriptions_start_throws") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  std::move(stop).Cancel();
}

SubscriptionEngine::~SubscriptionEngine() { Stop(); }

void SubscriptionEngine::Stop() noexcept {
  for (const auto& subscription : Subscriptions()) {
    subscription->Pause();
  }
  duckdb::TaskScheduler::BlockingScope blocking;
  _workers.Done();
  _workers.Wait();
  gInstance = nullptr;
}

void SubscriptionEngine::Launch(
  std::shared_ptr<SubscriptionState> subscription) {
  _workers.Add();
  irs::AsyncRuntime::Get()
    .Run([this, subscription = std::move(subscription)] {
      subscription->Supervise();
      _workers.Done();
    })
    .Detach();
}

}  // namespace sdb::replication
