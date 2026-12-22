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

#include "server/catalog/entry/role_helpers.hpp"

#include "server/catalog/permissions.hpp"
#include "server/network/pg/auth/scram.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/session/settings/read.hpp"
#include "server/catalog/static_strings.hpp"
#include <string_view>

#include "server/network/credentials.hpp"
#include "server/catalog/system/oids.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/config.hpp"

namespace sdb::catalog {
namespace {

bool HashesEmptyPassword(std::string_view role, std::string_view password) {
  if (network::IsMd5Verifier(password)) {
    return network::VerifyCleartextAgainstMd5(password, role, "");
  }
  const auto verifier = network::ParseScramVerifier(password);
  return verifier && network::VerifyCleartextAgainstScram(*verifier, "");
}

}  // namespace

void RequireUnreservedRoleName(const duckdb::Identifier& name) {
  const auto& text = name.GetIdentifierName();
  if (text == irs::StaticStrings::kPublic || text == "none") {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_RESERVED_NAME),
                    ERR_MSG("role name \"", text, "\" is reserved"));
  }
  if (text.starts_with("pg_")) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_RESERVED_NAME),
      ERR_MSG("role name \"", text, "\" is reserved"),
      ERR_DETAIL("Role names starting with \"pg_\" are reserved."));
  }
}

std::string StoredPassword(duckdb::ClientContext& context,
                           std::string_view role, std::string_view password) {
  if (password.empty() || HashesEmptyPassword(role, password)) {
    ConnectionContext::Get(context).AddNotice(SQL_ERROR_DATA(
      ERR_CODE(ERRCODE_SUCCESSFUL_COMPLETION),
      ERR_MSG("empty string is not a valid password, clearing password")));
    return {};
  }
  if (network::IsScramVerifier(password) || network::IsMd5Verifier(password)) {
    return std::string{password};
  }
  if (irs::GetEnumSetting<PasswordEncryption>(context, "password_encryption") ==
      PasswordEncryption::Md5) {
    return irs::pg::BuildMd5Verifier(role, password);
  }
  auto verifier = network::BuildScramVerifierString(password);
  if (!verifier) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("could not hash the password"));
  }
  return *verifier;
}

duckdb::idx_t GrantorOfMembership(duckdb::ClientContext& context) {
  if (duckdb::Role(context).is_superuser) {
    return pg::kRootUser;
  }
  return ConnectionContext::Get(context).GetRoleId();
}

}  // namespace sdb::catalog
