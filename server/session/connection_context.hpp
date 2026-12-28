////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#pragma once

#include <absl/cleanup/cleanup.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/memory/pointer_union.hpp"
#include "iresearch/utils/sync/lazy.hpp"
#include "server/catalog/login.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/session.hpp"
#include "server/replication/origin_session.hpp"
#include "server/session/progress/registry.hpp"
#include "server/session/settings/config.hpp"
#include "server/storage/backup/session.hpp"

namespace sdb::otel {

struct LogRecord;
struct Span;
struct Metric;
template<typename Record>
struct ExportRequest;

}  // namespace sdb::otel
namespace sdb::connector {

struct EsBulkInput;
class CopyOutput;

}  // namespace sdb::connector
namespace sdb::connector::ai {

class AIQuery;

}  // namespace sdb::connector::ai
namespace sdb::replication {

struct ReplBatch;

}  // namespace sdb::replication
namespace sdb::network::pg {

class WireSinkContext;

}  // namespace sdb::network::pg
namespace irs::pg {

class CopyInBatches;

}  // namespace irs::pg
namespace sdb::network {

class CancelRegistry;
class SendGate;

}  // namespace sdb::network
namespace sdb::pg {

struct LoginCheck {
  catalog::Login login;
  bool superuser = false;
  int32_t role_conn_limit = -1;
  int32_t database_conn_limit = -1;
  irs::pg::SqlErrorData error;
};

LoginCheck RequireLoginRole(std::string_view user, std::string_view dbname);

void CheckConnectionLimits(const LoginCheck& login, std::string_view user,
                           std::string_view dbname);

bool TerminateBackend(duckdb::ClientContext& context, int32_t pid);

}  // namespace sdb::pg
namespace sdb {

using SideChannel =
  PointerUnion<irs::pg::CopyInBatches, otel::ExportRequest<otel::LogRecord>,
               otel::ExportRequest<otel::Span>,
               otel::ExportRequest<otel::Metric>, connector::EsBulkInput,
               replication::ReplBatch, connector::CopyOutput>;

catalog::Login LoginAs(catalog::Oid role, catalog::Oid database);
catalog::Login EmbeddedLogin();

struct SessionIdentity {
  catalog::Login login;
  std::string_view system_user;
  std::string_view claims;
  message::Buffer* send_buffer = nullptr;
  network::SendGate* send_gate = nullptr;
  network::CancelRegistry* cancel_registry = nullptr;
  std::shared_ptr<const pg::ClientNetwork> network;
  std::string work;
};

class ConnectionContext final : public duckdb::ClientContext {
 public:
  explicit ConnectionContext(const SessionIdentity& identity);
  ~ConnectionContext() final;

  static ConnectionContext& Get(duckdb::ClientContext& context) noexcept {
    return static_cast<ConnectionContext&>(context);
  }

  std::string_view User() const noexcept { return _user; }
  std::string_view SystemUser() const noexcept { return _system_user; }
  std::string_view LoginClaims() const noexcept { return _login_claims; }
  int32_t GetBackendPid() const noexcept {
    return Session().LoggedIn().process;
  }
  auto* GetCancelRegistry() const noexcept { return _cancel_registry; }

  void ChooseRole(catalog::Oid role);
  void SetSessionRole(catalog::Oid role);
  void ApplyLoginSettings();
  void StartWith(std::string_view setting, std::string_view value,
                 const catalog::RoleAccess& role);
  void WorkForServer();
  void LeaveRegistry();

  auto* GetSendBuffer() const noexcept { return _send_buffer; }
  auto* GetSendGate() const noexcept { return _send_gate; }

  template<typename T>
  void SetSideChannel(T* value) {
    _side_channel.Set(value);
  }

  template<typename T>
  T* GetSideChannel() const {
    return _side_channel.Get<T>();
  }

  void PreventInTransactionBlock(std::string_view statement) const;

  bool HasNotices() const { return _notices.load(std::memory_order_relaxed); }

  template<typename Fn>
  void ConsumeNotices(Fn&& fn) {
    auto* node = _notices.exchange(nullptr, std::memory_order_acquire);
    NoticeNode* fifo = nullptr;
    while (node) {
      auto* next = std::exchange(node->next, fifo);
      fifo = std::exchange(node, next);
    }
    absl::Cleanup free_rest = [&fifo] {
      while (fifo) {
        delete std::exchange(fifo, fifo->next);
      }
    };
    while (fifo) {
      std::unique_ptr<NoticeNode> current{std::exchange(fifo, fifo->next)};
      fn(current->data);
    }
  }

  std::optional<std::string> Get(std::string_view key);

  void SetSetting(std::string_view key, const duckdb::Value& value);

  void OnTransactionEnd(bool committed) noexcept;

  [[nodiscard]] auto InternalStatements() noexcept {
    ++_internal_statements;
    return absl::Cleanup{[this] { --_internal_statements; }};
  }
  pg::ProgressMetrics& Progress() const noexcept { return _progress->metrics; }
  const std::shared_ptr<pg::ProgressSource>& ProgressSource() const noexcept {
    return _progress;
  }
  void ReportIdle();
  void ReportQuery(std::string_view query);

  std::atomic<int> copy_stdin_open_count = 0;

  std::shared_ptr<network::pg::WireSinkContext> wire_sink;

  irs::Lazy<std::shared_ptr<connector::ai::AIQuery>> ai_query;

  pg::ProgressCommand pending_copy_command = pg::ProgressCommand::None;
  pg::ProgressIoType pending_copy_io = pg::ProgressIoType::None;
  catalog::Oid pending_copy_relid = 0;

  uint32_t job_depth = 0;

  std::unique_ptr<replication::OriginSession> replication_origin;

  backup::BackupSession::Lease backup_lease;

  void AddNotice(irs::pg::SqlErrorData notice) final;
  void WarnUserNoThrow(irs::pg::SqlErrorData warning) noexcept final;
  void OnSettingChange(std::string_view name, duckdb::SetScope scope,
                       duckdb::OwnSetting previous) final;
  void OnQueryBegin() final;
  void OnQueryEnd() final;
  void OnBoundPlan(std::unique_ptr<duckdb::LogicalOperator>& plan) final;
  void OnShownPlan(duckdb::Binder& binder, duckdb::LogicalOperator& plan,
                   duckdb::PreparedStatementData& prepared) final;
  duckdb::optional_ptr<duckdb::CopyOutputGate> GetCopyOutputGate(
    std::string_view file_path) final;

 private:
  struct NoticeNode {
    irs::pg::SqlErrorData data;
    NoticeNode* next;
  };

  struct SavedSetting {
    duckdb::OwnSetting own;
    catalog::Oid session_role = 0;
    catalog::Oid chosen_role = 0;
  };

  struct ChangedSetting {
    SavedSetting before;
    std::optional<SavedSetting> after_commit;
  };

  bool Listed() const noexcept {
    return _progress->client_backend || !_work.empty();
  }
  void PublishSuperuser();
  void PublishApplicationName();
  void ResetAIQuery() noexcept;

  std::string LogText(const irs::pg::SqlErrorData& notice) const;
  void QueueForClient(irs::pg::SqlErrorData notice);

  void Save(std::string_view name, bool is_local, duckdb::OwnSetting previous);
  void Restore(std::string_view name, const SavedSetting& saved) noexcept;

  const std::string _user;
  const std::string _system_user;
  const std::string _login_claims;
  const std::string _work;
  network::CancelRegistry* const _cancel_registry;
  message::Buffer* const _send_buffer;
  network::SendGate* const _send_gate;
  SideChannel _side_channel;
  std::atomic<NoticeNode*> _notices{nullptr};
  std::shared_ptr<pg::ProgressSource> _progress;
  irs::containers::NodeHashMap<std::string, ChangedSetting,
                               duckdb::CaseInsensitiveStringHashFunction,
                               duckdb::CaseInsensitiveStringEquality>
    _changed_settings;
  uint64_t _published_settings = 0;
  uint32_t _internal_statements = 0;
  bool _query_in_transaction = false;
};

}  // namespace sdb
