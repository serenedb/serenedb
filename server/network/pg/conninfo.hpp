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

#include <absl/functional/function_ref.h>

#include <chrono>
#include <cstdint>
#include <magic_enum/magic_enum.hpp>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace irs::pg {

enum class SslMode : uint8_t {
  Disable,
  Allow,
  Prefer,
  Require,
  VerifyCa,
  VerifyFull,
};

enum class SslNegotiation : uint8_t {
  Postgres,
  Direct,
};

enum class SslCertMode : uint8_t {
  Disable,
  Allow,
  Require,
};

enum class ChannelBinding : uint8_t {
  Disable,
  Prefer,
  Require,
};

enum class SessionAttrs : uint8_t {
  Any,
  ReadWrite,
  ReadOnly,
  Primary,
  Standby,
  PreferStandby,
};

enum class Encryption : uint8_t {
  Plain,
  Tls,
};

inline constexpr uint32_t kAuthOk = 0;
inline constexpr uint32_t kAuthPassword = 3;
inline constexpr uint32_t kAuthMd5 = 5;
inline constexpr uint32_t kAuthGss = 7;
inline constexpr uint32_t kAuthGssContinue = 8;
inline constexpr uint32_t kAuthSspi = 9;
inline constexpr uint32_t kAuthSasl = 10;
inline constexpr uint32_t kAuthSaslContinue = 11;
inline constexpr uint32_t kAuthSaslFinal = 12;

inline constexpr uint32_t kProtocol30 = (3 << 16) | 0;
inline constexpr uint32_t kProtocol32 = (3 << 16) | 2;

struct RequireAuth {
  uint32_t methods = ~uint32_t{0};
  bool scram = true;
  bool oauth = true;
  bool required = false;
  std::string text;

  bool Allows(uint32_t request) const noexcept {
    return request < 32 && (methods & (uint32_t{1} << request)) != 0;
  }

  bool operator==(const RequireAuth&) const = default;
};

struct ConnHost {
  std::string host;
  std::string hostaddr;
  std::string port;

  bool IsUnixSocket() const noexcept {
    return hostaddr.empty() && (host.starts_with('/') || host.starts_with('@'));
  }

  bool operator==(const ConnHost&) const = default;
};

struct ConnInfo {
  std::vector<ConnHost> hosts;
  std::string user;
  std::string password;
  std::string dbname;
  std::string application_name;
  std::string fallback_application_name;
  std::string options;
  std::string client_encoding;
  std::string replication;
  SslMode sslmode = SslMode::Prefer;
  SslNegotiation sslnegotiation = SslNegotiation::Postgres;
  SslCertMode sslcertmode = SslCertMode::Allow;
  std::string sslrootcert;
  std::string sslcert;
  std::string sslkey;
  std::string sslpassword;
  std::string sslcrl;
  std::string sslcrldir;
  bool sslsni = true;
  int32_t ssl_min_protocol_version = 0;
  int32_t ssl_max_protocol_version = 0;
  ChannelBinding channel_binding = ChannelBinding::Prefer;
  SessionAttrs target_session_attrs = SessionAttrs::Any;
  bool load_balance_hosts = false;
  bool keepalives = true;
  std::string passfile;
  std::string requirepeer;
  RequireAuth require_auth;
  std::chrono::seconds connect_timeout{0};
  int32_t keepalives_idle = 0;
  int32_t keepalives_interval = 0;
  int32_t keepalives_count = 0;
  int32_t tcp_user_timeout = 0;
  uint32_t min_protocol_version = kProtocol30;
  uint32_t max_protocol_version = kProtocol30;
  std::string scram_client_key;
  std::string scram_server_key;

  bool operator==(const ConnInfo&) const = default;
};

struct ConnOption {
  std::string_view name;
  const char* envvar = nullptr;
  const char* compiled = nullptr;
  bool secret = false;
  bool server_file = false;
  bool any_owner = false;
};

std::span<const ConnOption> ConnOptions() noexcept;

struct ConnInfoValue {
  std::string_view name;
  std::string value;
};

std::string HomeFile(std::string_view name);
bool FileExists(const std::string& path);

void ParseKeywordValues(
  std::string_view text,
  absl::FunctionRef<void(std::string_view name, std::string value)> store);
std::vector<ConnInfoValue> ConnInfoValues(std::string_view conninfo);
std::string WithoutSecrets(std::string_view conninfo);
ConnInfo ParseConnInfo(std::string_view conninfo, bool use_defaults);
ConnInfo ParseConnInfo(std::span<const ConnInfoValue> given, bool use_defaults);

bool NamesServerFiles(std::string_view conninfo);

std::string PasswordFromFile(const ConnInfo& conninfo, const ConnHost& host);

void ArrangeHosts(ConnInfo& conninfo, uint64_t seed, bool any_session);

std::span<const Encryption> EncryptionOrder(const ConnInfo& conninfo,
                                            const ConnHost& host);

}  // namespace irs::pg

template<>
constexpr magic_enum::customize::customize_t
magic_enum::customize::enum_name<irs::pg::SslMode>(
  irs::pg::SslMode mode) noexcept {
  switch (mode) {
    case irs::pg::SslMode::Disable:
      return "disable";
    case irs::pg::SslMode::Allow:
      return "allow";
    case irs::pg::SslMode::Prefer:
      return "prefer";
    case irs::pg::SslMode::Require:
      return "require";
    case irs::pg::SslMode::VerifyCa:
      return "verify-ca";
    case irs::pg::SslMode::VerifyFull:
      return "verify-full";
  }
  return default_tag;
}
