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

#include <cstdint>
#include <string>
#include <string_view>
#include <yaclib/coro/task.hpp>

#include "network/credentials.h"
#include "network/http/common.h"
#include "network/pg/hba.h"
#include "network/pg/login.h"

namespace sdb::network::http {

struct AuthContext {
  std::string user;
  std::string system_user;
  uint64_t role = 0;

  bool operator==(const AuthContext&) const = default;
};

struct AuthResult {
  // None = authenticated (context valid); otherwise the HTTP status to return
  // (401 with WWW-Authenticate).
  HttpStatus status = HttpStatus::None;
  AuthContext context;
};

class HttpAuthenticator {
 public:
  explicit HttpAuthenticator(const network::CredentialProvider* credentials)
    : _credentials{credentials} {}

  bool Enabled() const noexcept { return _credentials != nullptr; }

  yaclib::Task<AuthResult> Authenticate(std::string_view authorization_header,
                                        const pg::LoginPeer& peer,
                                        std::string_view database,
                                        pg::hba::HostLookup& host,
                                        pg::LoginServices& services) const;

 private:
  const network::CredentialProvider* _credentials;
};

}  // namespace sdb::network::http
