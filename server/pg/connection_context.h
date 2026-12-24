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
#include <iresearch/common/case_insensitive_map.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/utils/pg/sql_error.hpp>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "backup/backup_session.h"
#include "catalog/login.h"
#include "catalog/oid.h"
#include "catalog/session.h"
#include "pg/progress_registry.h"
#include "query/config.h"
#include "replication/origin_session.h"
#include "server/utils/message_buffer.h"
#include "server/utils/pointer_union.h"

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

}  // namespace sdb::pg
namespace sdb {

using SideChannel =
  PointerUnion<irs::pg::CopyInBatches, otel::ExportRequest<otel::LogRecord>,
               otel::ExportRequest<otel::Span>,
               otel::ExportRequest<otel::Metric>, connector::EsBulkInput,
               replication::ReplBatch, connector::CopyOutput>;

catalog::Login LoginAs(catalog::Oid role, catalog::Oid database);

struct SessionIdentity {
  catalog::Login login;
  std::string_view system_user;
  std::string_view claims;
  message::Buffer* send_buffer = nullptr;
  network::SendGate* send_gate = nullptr;
  network::CancelRegistry* cancel_registry = nullptr;
  bool client_backend = false;
};

class ConnectionContext final : public duckdb::ClientContext {
 public:
  explicit ConnectionContext(const SessionIdentity& identity);
  ~ConnectionContext() final;

  static ConnectionContext& Get(duckdb::ClientContext& context) noexcept {
    return static_cast<ConnectionContext&>(context);
  }

  const std::string& User() const noexcept { return _user; }
  const std::string& SystemUser() const noexcept { return _system_user; }
  const std::string& LoginClaims() const noexcept { return _login_claims; }
  int32_t GetBackendPid() const noexcept {
    return Session().LoggedIn().process;
  }
  auto* GetCancelRegistry() const noexcept { return _cancel_registry; }

  std::string CurrentUserName() const;
  std::string SessionUserName() const;
  void SetCurrentRole(catalog::Oid role);
  void SetSessionRole(catalog::Oid role);
  void ApplyLoginSettings();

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

  void SetInTransactionBlock(bool value) noexcept {
    _in_transaction_block = value;
  }
  void PreventInTransactionBlock(std::string_view statement) const;

  void AddNotice(irs::pg::SqlErrorData notice) {
    auto* node = new NoticeNode{std::move(notice), nullptr};
    node->next = _notices.load(std::memory_order_relaxed);
    while (!_notices.compare_exchange_weak(
      node->next, node, std::memory_order_release, std::memory_order_relaxed)) {
    }
  }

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

  std::string GetTimeZone() const;

  std::optional<std::string> Get(std::string_view key);

  void SetSetting(std::string_view key, std::string value);
  void SetSettingChecked(std::string_view key, std::string value);
  void KeepSettingAsDefault(std::string_view key);
  static uint64_t GlobalSettingsEpoch() noexcept;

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
  void ReportRefusedQuery(std::string_view query);

  std::atomic<int> copy_stdin_open_count = 0;

  std::shared_ptr<network::pg::WireSinkContext> wire_sink;

  pg::ProgressCommand pending_copy_command = pg::ProgressCommand::None;
  pg::ProgressIoType pending_copy_io = pg::ProgressIoType::None;
  catalog::Oid pending_copy_relid = 0;

  uint32_t job_depth = 0;

  std::unique_ptr<replication::OriginSession> replication_origin;

  backup::BackupSession::Lease backup_lease;

  bool EmitWarning(const char* message, std::string_view subtype) final;
  void OnSettingChange(const std::string& name, duckdb::SetScope scope,
                       const duckdb::Value& previous) final;
  void OnQueryBegin() final;
  void OnQueryEnd() final;
  void OnBoundPlan(duckdb::Binder& binder, duckdb::LogicalOperator& plan) final;
  duckdb::optional_ptr<duckdb::CopyOutputGate> GetCopyOutputGate(
    const std::string& file_path) final;

 private:
  struct NoticeNode {
    irs::pg::SqlErrorData data;
    NoticeNode* next;
  };

  struct SavedSetting {
    duckdb::Value value;
    catalog::Oid session_role = 0;
    catalog::Oid current_role = 0;
  };

  struct ChangedSetting {
    SavedSetting before;
    std::optional<SavedSetting> after_commit;
  };

  std::string RoleName(catalog::Oid role) const;
  void PublishSuperuser();

  void Save(std::string_view name, bool is_local, duckdb::Value previous);
  void Restore(const std::string& name, SavedSetting saved) noexcept;

  const std::string _user;
  const std::string _system_user;
  const std::string _login_claims;
  network::CancelRegistry* const _cancel_registry;
  message::Buffer* const _send_buffer;
  network::SendGate* const _send_gate;
  SideChannel _side_channel;
  std::atomic<NoticeNode*> _notices{nullptr};
  std::shared_ptr<pg::ProgressSource> _progress;
  duckdb::case_insensitive_map_t<ChangedSetting> _changed_settings;
  uint32_t _internal_statements = 0;
  bool _in_transaction_block = false;
  bool _query_in_transaction = false;
};

std::shared_ptr<duckdb::ClientContext> CreateClientContext();

std::unique_ptr<duckdb::Connection> MakeConnection(
  const SessionIdentity& identity);

struct NoticeTarget {
  std::string_view what;
  std::string_view name;
  ConnectionContext* forward_to = nullptr;
};

void HandNotices(ConnectionContext& ctx, const NoticeTarget& target);

struct SystemConnection {
  SystemConnection(const SessionIdentity& identity,
                   const NoticeTarget& notices);
  SystemConnection(const SystemConnection&) = delete;
  SystemConnection& operator=(const SystemConnection&) = delete;
  ~SystemConnection();

  std::unique_ptr<duckdb::Connection> conn;
  pg::ProgressRegistration progress;
  NoticeTarget notices;
};

}  // namespace sdb
