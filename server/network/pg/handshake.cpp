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

#include "server/network/pg/handshake.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/container/inlined_vector.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <sys/stat.h>
#include <unistd.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/network/pg/protocol.hpp"
#include "server/network/pg/wire.hpp"

namespace irs::pg {
namespace {

constexpr std::string_view kNoPassword = "fe_sendauth: no password supplied";

std::string_view AuthDescription(uint32_t request) {
  switch (request) {
    case kAuthPassword:
      return "server requested a cleartext password";
    case kAuthMd5:
      return "server requested a hashed password";
    case kAuthGss:
    case kAuthGssContinue:
      return "server requested GSSAPI authentication";
    case kAuthSspi:
      return "server requested SSPI authentication";
    case kAuthSasl:
    case kAuthSaslContinue:
    case kAuthSaslFinal:
      return "server requested SASL authentication";
    default:
      return "server requested an unknown authentication type";
  }
}

}  // namespace

void StoreParameter(std::vector<ServerParameter>& parameters,
                    std::string_view payload) {
  const auto separator = payload.find('\0');
  if (separator == std::string_view::npos) {
    return;
  }
  const auto name = payload.substr(0, separator);
  auto value = payload.substr(separator + 1);
  value = value.substr(0, value.find('\0'));
  const auto it = absl::c_find_if(
    parameters,
    [&](const ServerParameter& entry) { return entry.name == name; });
  if (it == parameters.end()) {
    parameters.push_back({std::string{name}, std::string{value}});
  } else {
    it->value = value;
  }
}

std::string_view FindParameter(std::span<const ServerParameter> parameters,
                               std::string_view name) noexcept {
  const auto it = absl::c_find_if(
    parameters,
    [&](const ServerParameter& entry) { return entry.name == name; });
  return it == parameters.end() ? std::string_view{}
                                : std::string_view{it->value};
}

TlsSettings MakeTlsSettings(const ConnInfo& conninfo) {
  constexpr std::string_view kRootHint =
    "\nEither provide the file, use the system's trusted roots with "
    "sslrootcert=system, or change sslmode to disable server certificate "
    "verification.";
  auto root = conninfo.sslrootcert.empty() ? HomeFile(".postgresql/root.crt")
                                           : conninfo.sslrootcert;
  const bool system = root == "system";
  const bool have_root = system || FileExists(root);
  if (!have_root && (conninfo.sslmode == SslMode::VerifyCa ||
                     conninfo.sslmode == SslMode::VerifyFull)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_CONNECTION_FAILURE),
      ERR_MSG(
        root.empty()
          ? "could not get home directory to locate root certificate file"
          : absl::StrCat("root certificate file \"", root, "\" does not exist"),
        kRootHint));
  }
  TlsSettings settings{
    .verify_peer = have_root,
    .verify_host = conninfo.sslmode == SslMode::VerifyFull,
    .sni = conninfo.sslsni,
    .root_cert = have_root && !system ? std::move(root) : std::string{},
    .key_password = conninfo.sslpassword,
    .min_version = conninfo.ssl_min_protocol_version,
    .max_version = conninfo.ssl_max_protocol_version,
  };
  if (have_root && !system) {
    settings.crl_file = conninfo.sslcrl;
    settings.crl_dir = conninfo.sslcrldir;
  }
  if (conninfo.sslcertmode != SslCertMode::Disable &&
      FileExists(conninfo.sslcert)) {
    auto key = conninfo.sslkey.empty() ? HomeFile(".postgresql/postgresql.key")
                                       : conninfo.sslkey;
    struct stat status{};
    if (key.empty() || ::stat(key.c_str(), &status) != 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_CONNECTION_FAILURE),
        ERR_MSG("certificate present, but not private key file \"", key, "\""));
    }
    if (!S_ISREG(status.st_mode)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_CONNECTION_FAILURE),
        ERR_MSG("private key file \"", key, "\" is not a regular file"));
    }
    if ((status.st_uid == ::geteuid() &&
         (status.st_mode & (S_IRWXG | S_IRWXO)) != 0) ||
        (status.st_uid == 0 &&
         (status.st_mode & (S_IWGRP | S_IXGRP | S_IRWXO)) != 0)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_CONNECTION_FAILURE),
        ERR_MSG("private key file \"", key,
                "\" has group or world access; file must have permissions "
                "u=rw (0600) or less if owned by the current user, or "
                "permissions u=rw,g=r (0640) or less if owned by root"));
    }
    settings.cert_file = conninfo.sslcert;
    settings.key_file = std::move(key);
  }
  return settings;
}

std::string SocketPath(const ConnHost& host) {
  return absl::StrCat(host.host, "/.s.PGSQL.", host.port);
}

std::string ServerIdentity(const ConnHost& host, std::string_view address) {
  if (host.IsUnixSocket()) {
    return absl::StrCat("connection to server on socket \"", SocketPath(host),
                        "\" failed");
  }
  const std::string_view shown =
    host.hostaddr.empty() ? host.host : host.hostaddr;
  if (host.hostaddr.empty() && !address.empty() && shown != address) {
    return absl::StrCat("connection to server at \"", shown, "\" (", address,
                        "), port ", host.port, " failed");
  }
  return absl::StrCat("connection to server at \"", shown, "\", port ",
                      host.port, " failed");
}

std::string_view CheckConnInfo(const ConnInfo& conninfo) {
  if (conninfo.sslrootcert != "system") {
    return {};
  }
  switch (conninfo.sslmode) {
    case SslMode::Disable:
      return "weak sslmode \"disable\" may not be used with "
             "sslrootcert=system (use \"verify-full\")";
    case SslMode::Allow:
      return "weak sslmode \"allow\" may not be used with "
             "sslrootcert=system (use \"verify-full\")";
    case SslMode::Prefer:
      return "weak sslmode \"prefer\" may not be used with "
             "sslrootcert=system (use \"verify-full\")";
    case SslMode::Require:
      return "weak sslmode \"require\" may not be used with "
             "sslrootcert=system (use \"verify-full\")";
    case SslMode::VerifyCa:
      return "weak sslmode \"verify-ca\" may not be used with "
             "sslrootcert=system (use \"verify-full\")";
    case SslMode::VerifyFull:
      break;
  }
  return {};
}

SslAnswer OnSslAnswer(char answer, SslMode mode, std::string& error) {
  if (answer == 'S') {
    return SslAnswer::Tls;
  }
  if (answer == 'N') {
    if (mode == SslMode::Prefer) {
      return SslAnswer::Plain;
    }
    error = "server does not support SSL, but SSL was required";
    return SslAnswer::Fail;
  }
  error = absl::StrCat("received invalid response to SSL negotiation: ",
                       std::string_view{&answer, 1});
  return SslAnswer::Fail;
}

Handshake::Handshake(const ConnInfo& conninfo, const ConnHost& host,
                     const StartupOptions& options, bool tls,
                     std::string binding, bool certificate_requested)
  : _conninfo{conninfo},
    _options{options},
    _password{conninfo.password.empty() ? PasswordFromFile(conninfo, host)
                                        : conninfo.password},
    _binding{std::move(binding)},
    _tls{tls},
    _certificate_requested{certificate_requested},
    _version{conninfo.max_protocol_version} {}

void Handshake::Start(duckdb::message::Buffer& out) {
  const auto& user = _conninfo.user;
  const auto& database = _conninfo.dbname.empty() ? user : _conninfo.dbname;
  const auto options = absl::StrCat(
    _conninfo.options,
    _conninfo.options.empty() || _options.options.empty() ? "" : " ",
    _options.options);
  const std::string_view application_name =
    !_conninfo.application_name.empty() ? _conninfo.application_name
    : !_conninfo.fallback_application_name.empty()
      ? _conninfo.fallback_application_name
      : _options.application_name;
  const std::string_view replication =
    _options.replication.empty() ? _conninfo.replication : _options.replication;
  const std::string_view encoding =
    !_options.client_encoding.empty()
      ? std::string_view{_options.client_encoding}
    : !_conninfo.client_encoding.empty()
      ? std::string_view{_conninfo.client_encoding}
      : std::string_view{"UTF8"};
  absl::InlinedVector<StartupParameter, 6> parameters;
  parameters.push_back({"user", user});
  parameters.push_back({"database", database});
  if (!replication.empty()) {
    parameters.push_back({"replication", replication});
  }
  if (!options.empty()) {
    parameters.push_back({"options", options});
  }
  if (!application_name.empty()) {
    parameters.push_back({"application_name", application_name});
  }
  parameters.push_back({"client_encoding", encoding});
  WriteStartupMessage(out, _version, parameters);
}

Handshake::Step Handshake::Fail(int errcode, std::string message) {
  _error = {};
  _error.errcode = errcode;
  _text = absl::StrCat(message, "\n");
  _error.errmsg = std::move(message);
  _failure = Outcome::Stop;
  return Step::Failed;
}

Handshake::Step Handshake::Lost() {
  return Fail(ERRCODE_CONNECTION_FAILURE, std::string{kServerClosed});
}

std::string_view Handshake::Parameter(std::string_view name) const noexcept {
  return FindParameter(_parameters, name);
}

void Handshake::OnParameter(std::string_view payload) {
  StoreParameter(_parameters, payload);
  constexpr std::string_view kVersion{"server_version\0", 15};
  if (payload.starts_with(kVersion)) {
    const auto value = payload.substr(kVersion.size());
    (void)absl::SimpleAtoi(
      value.substr(0, value.find_first_of(std::string_view{".( \0", 4})),
      &_server_version);
  }
}

bool Handshake::NeedPassword() {
  _password_requested = true;
  if (_password.empty()) {
    Fail(ERRCODE_INVALID_PASSWORD, std::string{kNoPassword});
    return false;
  }
  return true;
}

bool Handshake::CheckRequest(uint32_t request) {
  if (_conninfo.sslcertmode == SslCertMode::Require && request == kAuthOk) {
    if (!_certificate_requested) {
      Fail(ERRCODE_CONNECTION_FAILURE,
           "server did not request an SSL certificate");
      return false;
    }
    if (!FileExists(_conninfo.sslcert)) {
      Fail(ERRCODE_CONNECTION_FAILURE,
           "server accepted connection without a valid SSL certificate");
      return false;
    }
  }
  const auto& require = _conninfo.require_auth;
  if (!require.text.empty()) {
    std::string_view reason;
    if (request == kAuthOk) {
      if (require.required && !_finished_auth) {
        reason = "server did not complete authentication";
      }
    } else if (!require.Allows(request)) {
      reason = AuthDescription(request);
    }
    if (!reason.empty()) {
      Fail(ERRCODE_CONNECTION_FAILURE,
           absl::StrCat("authentication method requirement \"", require.text,
                        "\" failed: ", reason));
      return false;
    }
  }
  if (_conninfo.channel_binding == ChannelBinding::Require) {
    switch (request) {
      case kAuthSasl:
      case kAuthSaslContinue:
      case kAuthSaslFinal:
        break;
      case kAuthOk:
        if (!_scram || !_scram->ChannelBound()) {
          Fail(ERRCODE_CONNECTION_FAILURE,
               "channel binding required, but server authenticated client "
               "without channel binding");
          return false;
        }
        break;
      default:
        Fail(ERRCODE_CONNECTION_FAILURE,
             "channel binding required but not supported by server's "
             "authentication request");
        return false;
    }
  }
  return true;
}

Handshake::Step Handshake::StartSasl(std::string_view mechanisms,
                                     duckdb::message::Buffer& out) {
  std::string_view selected;
  while (!mechanisms.empty()) {
    const auto end = mechanisms.find('\0');
    const auto mechanism = mechanisms.substr(0, end);
    mechanisms.remove_prefix(end == std::string_view::npos ? mechanisms.size()
                                                           : end + 1);
    if (mechanism.empty()) {
      break;
    }
    if (mechanism == ScramClient::kMechanismPlus) {
      if (!_tls) {
        return Fail(ERRCODE_PROTOCOL_VIOLATION,
                    "server offered SCRAM-SHA-256-PLUS authentication over a "
                    "non-SSL connection");
      }
      if (_conninfo.channel_binding != ChannelBinding::Disable) {
        selected = ScramClient::kMechanismPlus;
      }
    } else if (mechanism == ScramClient::kMechanism && selected.empty()) {
      selected = ScramClient::kMechanism;
    } else if (mechanism == "OAUTHBEARER" && selected.empty()) {
      selected = "OAUTHBEARER";
    }
  }
  if (selected.empty()) {
    return Fail(ERRCODE_FEATURE_NOT_SUPPORTED,
                "none of the server's SASL authentication mechanisms are "
                "supported");
  }
  const bool oauth = selected == "OAUTHBEARER";
  const auto& require = _conninfo.require_auth;
  if (!require.text.empty() && !(oauth ? require.oauth : require.scram)) {
    return Fail(ERRCODE_CONNECTION_FAILURE,
                absl::StrCat("authentication method requirement \"",
                             require.text, "\" failed: server requested ",
                             selected, " authentication"));
  }
  const bool plus = selected == ScramClient::kMechanismPlus;
  if (_conninfo.channel_binding == ChannelBinding::Require && !plus) {
    return Fail(ERRCODE_CONNECTION_FAILURE,
                "channel binding is required, but server did not offer an "
                "authentication method that supports channel binding");
  }
  if (oauth) {
    if (_options.oauth_token.empty()) {
      return Fail(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION,
                  "server requested OAuth authentication, but no bearer "
                  "token is available");
    }
    _oauth = true;
    _finished_auth = true;
    WriteSaslInitialResponse(out, selected,
                             absl::StrCat("n,,\x01"
                                          "auth=Bearer ",
                                          _options.oauth_token, "\x01\x01"));
    return Step::Continue;
  }
  const bool keys =
    !_conninfo.scram_client_key.empty() && !_conninfo.scram_server_key.empty();
  if (!keys && !NeedPassword()) {
    return Step::Failed;
  }
  _password_requested = true;
  if (plus && _binding.empty()) {
    return Fail(ERRCODE_CONNECTION_FAILURE,
                "could not get server certificate hash");
  }
  _scram.emplace(_password, _conninfo.scram_client_key,
                 _conninfo.scram_server_key);
  const auto first = _scram->ClientFirst(
    plus, _tls && _conninfo.channel_binding != ChannelBinding::Disable,
    plus ? _binding : std::string{});
  if (!first) {
    return Fail(ERRCODE_CONNECTION_FAILURE, "could not generate nonce");
  }
  WriteSaslInitialResponse(out, selected, *first);
  return Step::Continue;
}

Handshake::Step Handshake::Authenticate(uint32_t request, std::string_view data,
                                        duckdb::message::Buffer& out) {
  if (!CheckRequest(request)) {
    return Step::Failed;
  }
  switch (request) {
    case kAuthOk:
      _authenticated = true;
      if (_options.require_password && !_password_requested) {
        Fail(ERRCODE_S_R_E_PROHIBITED_SQL_STATEMENT_ATTEMPTED,
             "password is required");
        _error.errdetail =
          "Non-superuser cannot connect if the server does not request a "
          "password.";
        _error.errhint =
          "Target server's authentication method must be changed, or set "
          "password_required=false in the subscription parameters.";
        return Step::Failed;
      }
      return Step::Continue;
    case kAuthPassword:
      if (!NeedPassword()) {
        return Step::Failed;
      }
      WritePasswordMessage(out, _password);
      _finished_auth = true;
      return Step::Continue;
    case kAuthMd5: {
      if (!NeedPassword()) {
        return Step::Failed;
      }
      if (data.size() < 4) {
        return Fail(ERRCODE_PROTOCOL_VIOLATION,
                    "received invalid authentication request");
      }
      const auto* salt = reinterpret_cast<const uint8_t*>(data.data());
      WritePasswordMessage(
        out, BuildMd5Response(BuildMd5Verifier(_conninfo.user, _password),
                              {salt, 4}));
      _finished_auth = true;
      return Step::Continue;
    }
    case kAuthSasl:
      return StartSasl(data, out);
    case kAuthSaslContinue:
    case kAuthSaslFinal: {
      const bool final = request == kAuthSaslFinal;
      if (_oauth) {
        if (final) {
          return Fail(ERRCODE_PROTOCOL_VIOLATION,
                      "server sent unexpected additional OAuth data");
        }
        WriteSaslResponse(out, "\x01");
        return Step::Continue;
      }
      if (!_scram) {
        return Fail(ERRCODE_PROTOCOL_VIOLATION,
                    "fe_sendauth: invalid authentication request from server: "
                    "AUTH_REQ_SASL_CONT without AUTH_REQ_SASL");
      }
      std::string error;
      if (final) {
        if (!_scram->ServerFinal(data, error)) {
          return Fail(ERRCODE_INVALID_PASSWORD, std::move(error));
        }
        _finished_auth = true;
        return Step::Continue;
      }
      const auto response = _scram->ServerFirst(data, error);
      if (!response) {
        return Fail(ERRCODE_INVALID_PASSWORD, std::move(error));
      }
      WriteSaslResponse(out, *response);
      return Step::Continue;
    }
    case 1:
      return Fail(ERRCODE_FEATURE_NOT_SUPPORTED,
                  "Kerberos 4 authentication not supported");
    case 2:
      return Fail(ERRCODE_FEATURE_NOT_SUPPORTED,
                  "Kerberos 5 authentication not supported");
    case 4:
      return Fail(ERRCODE_FEATURE_NOT_SUPPORTED,
                  "Crypt authentication not supported");
    case kAuthGss:
    case kAuthGssContinue:
      return Fail(ERRCODE_FEATURE_NOT_SUPPORTED,
                  "GSSAPI authentication not supported");
    case kAuthSspi:
      return Fail(ERRCODE_FEATURE_NOT_SUPPORTED,
                  "SSPI authentication not supported");
    default:
      return Fail(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        absl::StrCat("authentication method ", request, " not supported"));
  }
}

Handshake::Step Handshake::Negotiate(std::string_view payload) {
  constexpr std::string_view kInvalid =
    "received invalid protocol negotiation message: ";
  if (payload.size() < 2 * kInt32) {
    return Fail(ERRCODE_PROTOCOL_VIOLATION,
                absl::StrCat(kInvalid, "message too short"));
  }
  const uint32_t version = absl::big_endian::Load32(payload.data());
  const auto unsupported =
    static_cast<int32_t>(absl::big_endian::Load32(payload.data() + kInt32));
  std::string_view problem;
  if (version > _version) {
    problem = "server requested downgrade to a higher-numbered version";
  } else if (version < kProtocol30) {
    problem = "server requested downgrade to pre-3.0 protocol version";
  } else if (version == kProtocol30 + 1) {
    problem = "server requested downgrade to non-existent 3.1 protocol version";
  } else if (unsupported < 0) {
    problem = "server reported negative number of unsupported parameters";
  } else if (version == _version && unsupported == 0) {
    problem = "server negotiated but asks for no changes";
  }
  if (!problem.empty()) {
    return Fail(ERRCODE_PROTOCOL_VIOLATION, absl::StrCat(kInvalid, problem));
  }
  const auto minimum = _conninfo.min_protocol_version;
  if (version < minimum) {
    return Fail(ERRCODE_PROTOCOL_VIOLATION,
                absl::StrCat("server only supports protocol version ",
                             version >> 16, ".", version & 0xFFFF,
                             ", but \"min_protocol_version\" was set to ",
                             minimum >> 16, ".", minimum & 0xFFFF));
  }
  _version = version;
  if (unsupported == 0) {
    return Step::Continue;
  }
  const auto names = payload.substr(2 * kInt32);
  const auto end = names.find('\0');
  if (end == std::string_view::npos) {
    return Fail(ERRCODE_PROTOCOL_VIOLATION,
                absl::StrCat(kInvalid, "message too short"));
  }
  const auto name = names.substr(0, end);
  return Fail(
    ERRCODE_PROTOCOL_VIOLATION,
    name.starts_with("_pq_.")
      ? absl::StrCat(kInvalid,
                     "server reported an unsupported parameter that was not "
                     "requested (\"",
                     name, "\")")
      : absl::StrCat(kInvalid,
                     "server reported unsupported parameter name without a "
                     "\"_pq_.\" prefix (\"",
                     name, "\")"));
}

Handshake::Step Handshake::On(char type, std::string_view payload,
                              duckdb::message::Buffer& out) {
  if (type == PQ_MSG_ERROR_RESPONSE) {
    _error = ParseErrorResponse(payload);
    _text = FormatDiagnostic(payload, {});
    _failure = _authenticated ? Outcome::Stop
               : _error.errcode == ERRCODE_CANNOT_CONNECT_NOW
                 ? Outcome::NextHost
                 : Outcome::NextEncryption;
    return Step::Failed;
  }
  if (!_authenticated) {
    switch (type) {
      case PQ_MSG_NEGOTIATE_PROTOCOL_VERSION:
        return Negotiate(payload);
      case PQ_MSG_AUTHENTICATION_REQUEST:
        if (payload.size() < kInt32) {
          return Fail(ERRCODE_PROTOCOL_VIOLATION,
                      "received invalid authentication request");
        }
        return Authenticate(absl::big_endian::Load32(payload.data()),
                            payload.substr(kInt32), out);
      default:
        return Fail(ERRCODE_PROTOCOL_VIOLATION,
                    absl::StrCat("expected authentication request from "
                                 "server, but received ",
                                 std::string_view{&type, 1}));
    }
  }
  switch (type) {
    case PQ_MSG_PARAMETER_STATUS:
      OnParameter(payload);
      return Step::Continue;
    case PQ_MSG_NOTICE_RESPONSE:
      return Step::Continue;
    case PQ_MSG_BACKEND_KEY_DATA:
      _backend_key = payload;
      return Step::Continue;
    case PQ_MSG_READY_FOR_QUERY:
      return Step::Ready;
    default:
      return Fail(ERRCODE_PROTOCOL_VIOLATION,
                  "unexpected message from server during startup");
  }
}

std::string_view SessionAttrsQuery(
  SessionAttrs attrs, std::span<const ServerParameter> parameters) {
  switch (attrs) {
    case SessionAttrs::Any:
      return {};
    case SessionAttrs::ReadWrite:
    case SessionAttrs::ReadOnly:
      return FindParameter(parameters, "default_transaction_read_only")
                   .empty() ||
                 FindParameter(parameters, "in_hot_standby").empty()
               ? std::string_view{"SHOW transaction_read_only"}
               : std::string_view{};
    case SessionAttrs::Primary:
    case SessionAttrs::Standby:
    case SessionAttrs::PreferStandby:
      return FindParameter(parameters, "in_hot_standby").empty()
               ? std::string_view{"SELECT pg_catalog.pg_is_in_recovery()"}
               : std::string_view{};
  }
  return {};
}

std::string_view SessionAttrsProblem(
  SessionAttrs attrs, std::span<const ServerParameter> parameters,
  std::string_view answer) {
  if (attrs == SessionAttrs::Any) {
    return {};
  }
  const bool by_recovery = attrs == SessionAttrs::Primary ||
                           attrs == SessionAttrs::Standby ||
                           attrs == SessionAttrs::PreferStandby;
  const bool hot_standby = FindParameter(parameters, "in_hot_standby") == "on";
  bool on = false;
  if (!answer.empty()) {
    on = answer == "t" || answer == "on";
  } else if (by_recovery) {
    on = hot_standby;
  } else {
    on = FindParameter(parameters, "default_transaction_read_only") == "on" ||
         hot_standby;
  }
  switch (attrs) {
    case SessionAttrs::ReadWrite:
      return on ? "session is read-only" : "";
    case SessionAttrs::ReadOnly:
      return on ? "" : "session is not read-only";
    case SessionAttrs::Primary:
      return on ? "server is in hot standby mode" : "";
    case SessionAttrs::Standby:
    case SessionAttrs::PreferStandby:
      return on ? "" : "server is not in hot standby mode";
    case SessionAttrs::Any:
      break;
  }
  return {};
}

}  // namespace irs::pg
