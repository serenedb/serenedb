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

#pragma once

#include <functional>
#include <iresearch/network/asio_ns.hpp>
#include <iresearch/pg/conninfo.hpp>
#include <iresearch/pg/handshake.hpp>
#include <iresearch/utils/pg/sql_error.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <vector>
#include <yaclib/async/promise.hpp>
#include <yaclib/coro/task.hpp>

#include "network/pg/pg_wire_session.h"

namespace sdb::replication {

using PublisherRow = std::vector<std::optional<std::string>>;

struct PublisherTls {
  PublisherTls(const irs::pg::ConnInfo& conninfo, size_t host_index);

  asio_ns::ssl::context tls{asio_ns::ssl::context::tls_client};
  std::string tls_error;
  bool certificate_requested = false;
};

class PublisherSession
  : private PublisherTls,
    public network::pg::PgWireSession<irs::network::SocketKind::Client> {
 public:
  PublisherSession(irs::network::IoExecutor& exec, irs::pg::ConnInfo conninfo,
                   size_t host_index, size_t encryption,
                   std::string application_name, bool require_password);

  int ServerVersion() const noexcept { return _server_version; }
  const irs::pg::SqlErrorData& Error() const noexcept { return _error; }
  size_t HostIndex() const noexcept { return _host_index; }
  size_t EncryptionAttempt() const noexcept { return _encryption; }
  irs::pg::Outcome Failure() const noexcept { return _failure; }

 protected:
  yaclib::Task<bool> Guarded(yaclib::Task<bool> task);
  yaclib::Task<bool> Connect();
  yaclib::Task<bool> Query(std::string_view sql,
                           std::vector<PublisherRow>* rows = nullptr);
  yaclib::Task<bool> ReadUntilReady(std::vector<PublisherRow>* rows);
  void SendQuery(std::string_view sql);
  void Fail(irs::pg::SqlErrorData error);
  void Fail(int errcode, std::string message);

  irs::pg::ConnInfo _conninfo;
  irs::pg::ConnHost _host;

 private:
  yaclib::Task<bool> OpenSocket();
  yaclib::Task<bool> NegotiateTls(bool& plain);
  yaclib::Task<bool> Authenticate(bool tls);
  yaclib::Task<bool> CheckSessionAttrs();
  void Failed(irs::pg::Outcome failure, std::string message);

  size_t _host_index;
  size_t _encryption;
  irs::pg::Outcome _failure = irs::pg::Outcome::Stop;
  irs::pg::StartupOptions _options;
  std::vector<irs::pg::ServerParameter> _parameters;
  int _server_version = 0;
  irs::pg::SqlErrorData _error;
};

struct PublisherResult {
  bool connected = false;
  bool ok = false;
  irs::pg::Outcome failure = irs::pg::Outcome::Stop;
  int server_version = 0;
  irs::pg::SqlErrorData error;
};

class PublisherCall final : public PublisherSession {
 public:
  using Body = std::function<yaclib::Task<bool>(PublisherCall&)>;

  using PublisherSession::PublisherSession;
  using PublisherSession::Query;

  void Start(Body body, yaclib::Promise<PublisherResult> promise);

 private:
  yaclib::Task<> Run(Body body, yaclib::Promise<PublisherResult> promise);
};

PublisherResult CallPublisher(const irs::pg::ConnInfo& conninfo,
                              std::string_view application_name,
                              bool require_password, PublisherCall::Body body);

}  // namespace sdb::replication
