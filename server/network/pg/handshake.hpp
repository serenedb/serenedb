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

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "server/network/auth/scram.hpp"
#include "server/network/pg/conninfo.hpp"

namespace irs::pg {

struct StartupOptions {
  std::string application_name;
  std::string replication;
  std::string options;
  std::string client_encoding;
  std::string oauth_token;
  bool require_password = false;
};

struct ServerParameter {
  std::string name;
  std::string value;
};

enum class Outcome : uint8_t {
  Connected,
  NextEncryption,
  NextHost,
  Stop,
};

struct TlsSettings {
  bool verify_peer = false;
  bool verify_host = false;
  bool sni = true;
  std::string root_cert;
  std::string crl_file;
  std::string crl_dir;
  std::string cert_file;
  std::string key_file;
  std::string key_password;
  int32_t min_version = 0;
  int32_t max_version = 0;
};

TlsSettings MakeTlsSettings(const ConnInfo& conninfo);

std::string SocketPath(const ConnHost& host);

std::string ServerIdentity(const ConnHost& host, std::string_view address);

std::string_view CheckConnInfo(const ConnInfo& conninfo);

enum class SslAnswer : uint8_t {
  Tls,
  Plain,
  Fail,
};

SslAnswer OnSslAnswer(char answer, SslMode mode, std::string& error);

inline constexpr std::string_view kServerClosed =
  "server closed the connection unexpectedly\n"
  "\tThis probably means the server terminated abnormally\n"
  "\tbefore or while processing the request.";

class Handshake {
 public:
  enum class Step : uint8_t {
    Continue,
    Ready,
    Failed,
  };

  Handshake(const ConnInfo& conninfo, const ConnHost& host,
            const StartupOptions& options, bool tls, std::string binding,
            bool certificate_requested);

  void Start(duckdb::message::Buffer& out);
  Step On(char type, std::string_view payload, duckdb::message::Buffer& out);
  Step Lost();

  const SqlErrorData& Error() const noexcept { return _error; }
  const std::string& ErrorText() const noexcept { return _text; }
  Outcome Failure() const noexcept { return _failure; }
  uint32_t ProtocolVersion() const noexcept { return _version; }
  int ServerVersion() const noexcept { return _server_version; }
  std::string_view Parameter(std::string_view name) const noexcept;
  const std::vector<ServerParameter>& Parameters() const noexcept {
    return _parameters;
  }
  const std::string& BackendKey() const noexcept { return _backend_key; }

 private:
  Step Fail(int errcode, std::string message);
  Step Negotiate(std::string_view payload);
  Step Authenticate(uint32_t request, std::string_view data,
                    duckdb::message::Buffer& out);
  Step StartSasl(std::string_view mechanisms, duckdb::message::Buffer& out);
  bool CheckRequest(uint32_t request);
  bool NeedPassword();
  void OnParameter(std::string_view payload);

  const ConnInfo& _conninfo;
  const StartupOptions& _options;
  std::string _password;
  std::string _binding;
  std::optional<ScramClient> _scram;
  bool _oauth = false;
  bool _tls;
  bool _certificate_requested;
  bool _password_requested = false;
  bool _finished_auth = false;
  bool _authenticated = false;
  Outcome _failure = Outcome::Stop;
  uint32_t _version;
  int _server_version = 0;
  SqlErrorData _error;
  std::string _text;
  std::vector<ServerParameter> _parameters;
  std::string _backend_key;
};

void StoreParameter(std::vector<ServerParameter>& parameters,
                    std::string_view payload);

std::string_view FindParameter(std::span<const ServerParameter> parameters,
                               std::string_view name) noexcept;

std::string_view SessionAttrsQuery(SessionAttrs attrs,
                                   std::span<const ServerParameter> parameters);

std::string_view SessionAttrsProblem(
  SessionAttrs attrs, std::span<const ServerParameter> parameters,
  std::string_view answer);

template<typename Attempt>
bool ConnectHosts(const ConnInfo& conninfo, uint64_t seed, Attempt&& attempt) {
  const bool fallback =
    conninfo.target_session_attrs == SessionAttrs::PreferStandby;
  const auto hosts = conninfo.hosts.size();
  for (size_t round = 0; round < (fallback ? 2 : 1) * hosts; ++round) {
    auto arranged = conninfo;
    ArrangeHosts(arranged, seed, round >= hosts);
    const auto& host = arranged.hosts[round % hosts];
    const auto order = EncryptionOrder(arranged, host);
    for (size_t encryption = 0; encryption < order.size(); ++encryption) {
      const Outcome outcome = attempt(arranged, host, order[encryption]);
      if (outcome == Outcome::Connected) {
        return true;
      }
      if (outcome == Outcome::NextHost) {
        break;
      }
      if (outcome == Outcome::Stop || encryption + 1 == order.size()) {
        return false;
      }
    }
  }
  return false;
}

}  // namespace irs::pg
