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

#include "pg/catalog/utils/acl.h"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <array>
#include <iresearch/parser/keyword_helper.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <utility>

#include "catalog/builtin.h"
#include "pg/catalog/utils/lookup.h"

using sdb::catalog::AclMode;
using sdb::catalog::Grant;
using sdb::catalog::kAclPrivileges;
using sdb::catalog::Kind;
using sdb::catalog::Oid;

namespace sdb::pg {
namespace {

constexpr auto kAclLetters = [] {
  std::array<char, std::size(kAclPrivileges)> letters{};
  for (size_t i = 0; i < letters.size(); ++i) {
    letters[i] = kAclPrivileges[i].letter;
  }
  return letters;
}();

constexpr bool Any(AclMode modes) noexcept {
  return modes != AclMode::NoRights;
}

bool IsAclNameChar(char c) {
  return absl::ascii_isalnum(static_cast<unsigned char>(c)) || c == '_' ||
         static_cast<unsigned char>(c) >= 0x80;
}

std::string ReadAclName(std::string_view& text) {
  std::string name;
  text = absl::StripLeadingAsciiWhitespace(text);
  bool quoted = false;
  size_t i = 0;
  for (;
       i < text.size() && (quoted || text[i] == '"' || IsAclNameChar(text[i]));
       ++i) {
    if (text[i] == '"') {
      if (!quoted) {
        quoted = true;
        continue;
      }
      if (i + 1 == text.size() || text[i + 1] != '"') {
        quoted = false;
        continue;
      }
      ++i;
    }
    name.push_back(text[i]);
  }
  text = absl::StripLeadingAsciiWhitespace(text.substr(i));
  return name;
}

irs::pg::SqlErrorData AclSyntaxError(std::string message,
                                     std::string_view hint = {}) {
  return SQL_ERROR_DATA(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                        ERR_MSG(std::move(message)), ERR_HINT(hint));
}

std::optional<Oid> AclRole(const catalog::CatalogView& view,
                           std::string_view name, bool oids,
                           std::optional<irs::pg::SqlErrorData>& error) {
  if (const auto* role = FindRole(view, name)) {
    return role->header.oid;
  }
  if (Oid oid = 0; oids && absl::SimpleAtoi(name, &oid)) {
    return oid;
  }
  error = SQL_ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                         ERR_MSG("role \"", name, "\" does not exist"));
  return std::nullopt;
}

void PutId(std::string& out, std::string_view name) {
  const bool safe = absl::c_all_of(
    name, [](unsigned char c) { return absl::ascii_isalnum(c) || c == '_'; });
  if (safe) {
    out.append(name);
    return;
  }
  duckdb::KeywordHelper::AppendQuotedAndEscaped(&out, name, '"');
}

void PutRole(std::string& out, Oid role, const catalog::CatalogView& view) {
  if (const auto name = RoleName(view, role); !name.empty()) {
    PutId(out, name);
    return;
  }
  absl::StrAppend(&out, role);
}

constexpr std::array<Grant, 2> BuiltinGrants(AclMode owner, AclMode others) {
  return {
    Grant{catalog::kBootstrapRole, catalog::kBootstrapRole, owner},
    Grant{catalog::kPublic, catalog::kBootstrapRole, others},
  };
}

}  // namespace

void AppendAcl(std::string& out, const Grant& grant,
               const catalog::CatalogView& view) {
  if (grant.role != catalog::kPublic) {
    PutRole(out, grant.role, view);
  }
  out.push_back('=');
  for (const auto& privilege : kAclPrivileges) {
    if (Any(grant.rights & privilege.mode)) {
      out.push_back(privilege.letter);
      if (Any(grant.options & privilege.mode)) {
        out.push_back('*');
      }
    }
  }
  out.push_back('/');
  PutRole(out, grant.grantor, view);
}

std::optional<irs::pg::SqlErrorData> ParseAcl(std::string_view text,
                                              const catalog::CatalogView& view,
                                              bool oids, Grant& grant) {
  auto grantee = ReadAclName(text);
  if (!text.starts_with('=')) {
    if (grantee != "group" && grantee != "user") {
      return AclSyntaxError(
        absl::StrCat("unrecognized key word: \"", grantee, "\""),
        "ACL key word must be \"group\" or \"user\".");
    }
    grantee = ReadAclName(text);
    if (grantee.empty()) {
      return AclSyntaxError(
        "missing name",
        "A name must follow the \"group\" or \"user\" key word.");
    }
    if (!text.starts_with('=')) {
      return AclSyntaxError("missing \"=\" sign");
    }
  }
  text.remove_prefix(1);
  grant = {};
  auto read = AclMode::NoRights;
  for (; !text.empty() &&
         (absl::ascii_isalpha(static_cast<unsigned char>(text.front())) ||
          text.front() == '*');
       text.remove_prefix(1)) {
    if (text.front() == '*') {
      grant.options |= read;
      continue;
    }
    const auto it = absl::c_find_if(kAclPrivileges, [&](const auto& privilege) {
      return privilege.letter == text.front();
    });
    if (it == std::end(kAclPrivileges)) {
      return AclSyntaxError(absl::StrCat(
        "invalid mode character: must be one of \"",
        std::string_view{kAclLetters.data(), kAclLetters.size()}, "\""));
    }
    read = it->mode;
    grant.rights |= read;
  }
  std::optional<irs::pg::SqlErrorData> error;
  if (!grantee.empty()) {
    const auto role = AclRole(view, grantee, oids, error);
    if (!role) {
      return error;
    }
    grant.role = *role;
  }
  grant.grantor = catalog::kBootstrapRole;
  if (text.starts_with('/')) {
    text.remove_prefix(1);
    const auto grantor = ReadAclName(text);
    if (grantor.empty()) {
      return AclSyntaxError("a name must follow the \"/\" sign");
    }
    const auto role = AclRole(view, grantor, oids, error);
    if (!role) {
      return error;
    }
    grant.grantor = *role;
  }
  if (!absl::StripLeadingAsciiWhitespace(text).empty()) {
    return AclSyntaxError("extra garbage at the end of the ACL specification");
  }
  return std::nullopt;
}

std::optional<std::span<const Grant>> GrantsOf(const catalog::Object& object) {
  static constexpr auto kRelation = BuiltinGrants(
    catalog::RightsOf(Kind::Table).privileges, AclMode::Select);
  static constexpr auto kSchema = BuiltinGrants(
    catalog::RightsOf(Kind::Schema).privileges, AclMode::Usage);
  const auto& header = object.header;
  if (header.grants_given) {
    return header.grants;
  }
  if (!catalog::IsBuiltin(header.oid)) {
    return std::nullopt;
  }
  switch (header.kind) {
    case Kind::SystemTable:
      return std::span{kRelation}.first(
        object.As<catalog::SystemTableDefinition>().superuser_only ? 1 : 2);
    case Kind::View:
      return kRelation;
    case Kind::Schema:
      return kSchema;
    default:
      return std::nullopt;
  }
}

std::optional<std::span<const Grant>> GrantsOf(const catalog::Object& object,
                                               Oid part) {
  const auto& parts = object.header.parts;
  const auto it = absl::c_find_if(
    parts, [&](const catalog::Part& each) { return each.oid == part; });
  if (it == parts.end() || it->grants.empty()) {
    return std::nullopt;
  }
  return it->grants;
}

}  // namespace sdb::pg
