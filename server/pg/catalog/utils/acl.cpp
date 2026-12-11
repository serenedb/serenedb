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

#include "pg/catalog/utils/acl.h"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <array>
#include <iresearch/catalog/catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/macro_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/view_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry_retriever.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/parser/keyword_helper.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <optional>
#include <ranges>
#include <span>
#include <tuple>

#include "catalog/base_catalog.h"
#include "catalog/catalog.h"
#include "catalog/cluster.h"
#include "pg/catalog/functions/pg_catalog/objectaddress.h"
#include "pg/catalog/utils/columns.h"

using irs::pg::kInvalidOid;

namespace sdb::pg {
namespace {

constexpr auto kAclModes = [] {
  std::array<char, std::size(duckdb::ACL_PRIVILEGES)> modes{};
  for (size_t i = 0; i < modes.size(); ++i) {
    modes[i] = duckdb::ACL_PRIVILEGES[i].letter;
  }
  return modes;
}();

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

std::optional<duckdb::idx_t> AclRole(
  const duckdb::SecuritySnapshot& roles, std::string_view name, bool oids,
  std::optional<irs::pg::SqlErrorData>& error) {
  if (const auto role = roles.FindByName(name); role.IsValid()) {
    return role.GetIndex();
  }
  if (duckdb::idx_t oid = 0; oids && absl::SimpleAtoi(name, &oid)) {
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
  out.append(duckdb::KeywordHelper::WriteQuotedAndEscaped(name, '"'));
}

void PutRole(std::string& out, duckdb::idx_t role,
             const duckdb::SecuritySnapshot& roles) {
  if (const auto name = roles.NameOf(role); !name.empty()) {
    PutId(out, name);
    return;
  }
  absl::StrAppend(&out, role);
}

std::string_view DefaultAclObjects(duckdb::CatalogType type) {
  switch (type) {
    case duckdb::CatalogType::SEQUENCE_ENTRY:
      return "sequences";
    case duckdb::CatalogType::MACRO_ENTRY:
      return "functions";
    case duckdb::CatalogType::TYPE_ENTRY:
      return "types";
    case duckdb::CatalogType::SCHEMA_ENTRY:
      return "schemas";
    default:
      return "relations";
  }
}

}  // namespace

void AppendAcl(std::string& out, const duckdb::AclItem& item,
               const duckdb::SecuritySnapshot& roles) {
  if (item.grantee != duckdb::ACL_ID_PUBLIC) {
    PutRole(out, item.grantee, roles);
  }
  out.push_back('=');
  for (const auto& p : duckdb::ACL_PRIVILEGES) {
    if ((item.privs & p.mode) != duckdb::AclMode::NoRights) {
      out.push_back(p.letter);
      if ((item.grant_option & p.mode) != duckdb::AclMode::NoRights) {
        out.push_back('*');
      }
    }
  }
  out.push_back('/');
  PutRole(out, item.grantor, roles);
}

std::optional<irs::pg::SqlErrorData> ParseAcl(
  std::string_view text, const duckdb::SecuritySnapshot& roles, bool oids,
  duckdb::AclItem& item) {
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
  item.privs = duckdb::AclMode::NoRights;
  item.grant_option = duckdb::AclMode::NoRights;
  auto read = duckdb::AclMode::NoRights;
  for (; !text.empty() &&
         (absl::ascii_isalpha(static_cast<unsigned char>(text.front())) ||
          text.front() == '*');
       text.remove_prefix(1)) {
    if (text.front() == '*') {
      item.grant_option |= read;
      continue;
    }
    const auto it = absl::c_find_if(
      duckdb::ACL_PRIVILEGES,
      [&](const auto& privilege) { return privilege.letter == text.front(); });
    if (it == std::end(duckdb::ACL_PRIVILEGES)) {
      return AclSyntaxError(absl::StrCat(
        "invalid mode character: must be one of \"",
        std::string_view{kAclModes.data(), kAclModes.size()}, "\""));
    }
    read = it->mode;
    item.privs |= read;
  }
  std::optional<irs::pg::SqlErrorData> error;
  if (grantee.empty()) {
    item.grantee = duckdb::ACL_ID_PUBLIC;
  } else if (const auto role = AclRole(roles, grantee, oids, error)) {
    item.grantee = *role;
  } else {
    return error;
  }
  item.grantor = kRootUser;
  if (text.starts_with('/')) {
    text.remove_prefix(1);
    const auto grantor = ReadAclName(text);
    if (grantor.empty()) {
      return AclSyntaxError("a name must follow the \"/\" sign");
    }
    const auto role = AclRole(roles, grantor, oids, error);
    if (!role) {
      return error;
    }
    item.grantor = *role;
  }
  if (!absl::StripLeadingAsciiWhitespace(text).empty()) {
    return AclSyntaxError("extra garbage at the end of the ACL specification");
  }
  return std::nullopt;
}

void VisitDefaultAcls(
  duckdb::ClientContext& context, const duckdb::CatalogEntry& database,
  absl::FunctionRef<void(const duckdb::DefaultAcl& row,
                         duckdb::optional_ptr<duckdb::CatalogEntry> schema)>
    visitor) {
  auto attached =
    duckdb::DatabaseManager::Get(context).GetDatabase(context, database.name);
  if (!attached || attached->oid != database.oid) {
    return;
  }
  auto& catalog = attached->GetCatalog().Cast<catalog::BaseCatalog>();
  const auto transaction = catalog.GetCatalogTransaction(context);
  for (const auto& row : database.Cast<duckdb::DatabaseEntry>().DefaultAcls()) {
    if (row.scope == kInvalidOid) {
      visitor(row, nullptr);
    } else if (auto schema = catalog.LookupOid(transaction, row.scope)) {
      visitor(row, schema);
    }
  }
}

std::string DescribeDefaultAcl(duckdb::ClientContext& context,
                               const duckdb::DefaultAcl& row,
                               std::string_view schema) {
  auto description = absl::StrCat(
    "default privileges on new ", DefaultAclObjects(row.objtype),
    " belonging to role ", catalog::RolesOf(&context)->NameOf(row.role));
  if (!schema.empty()) {
    absl::StrAppend(&description, " in schema ", schema);
  }
  return description;
}

void VisitRoleReferences(
  duckdb::ClientContext& context, duckdb::idx_t role,
  const duckdb::RoleAccess& viewer,
  absl::FunctionRef<void(const RoleReference& reference,
                         absl::FunctionRef<std::string()> describe)>
    visitor) {
  using enum duckdb::CatalogType;
  const duckdb::CatalogEntryRetriever retriever{context, viewer};
  const auto names = [&](std::span<const duckdb::AclItem> acl) {
    return absl::c_any_of(acl, [&](const duckdb::AclItem& item) {
      return item.grantee == role || item.grantor == role;
    });
  };
  const auto use = [&](const duckdb::Permissions& permissions) -> char {
    if (permissions.owner == role) {
      return 'o';
    }
    return names(permissions.acl) ? 'a' : '\0';
  };
  auto& cluster = catalog::ClusterOf(context);
  const auto cluster_transaction = cluster.GetCatalogTransaction(context);
  for (const auto& db :
       catalog::SereneDBDatabases(duckdb::DatabaseManager::Get(context))) {
    const bool database_shown = retriever.Shows(*db);
    auto& database = db->GetCatalog().Cast<catalog::SereneDBCatalog>();
    const auto transaction = database.GetCatalogTransaction(context);
    const auto entry = [&](duckdb::CatalogEntry& object) {
      if (object.type == INDEX_ENTRY) {
        return;
      }
      std::optional<bool> object_shown;
      const auto shown = [&] {
        if (!object_shown) {
          object_shown = database_shown && retriever.Shows(object);
        }
        return *object_shown;
      };
      const auto classid = duckdb::ObjectKindOf(object.type).pg_class;
      duckdb::idx_t overload = 0;
      const duckdb::Identifier* column = nullptr;
      bool named = false;
      bool owned = false;
      duckdb::AnyRoleReference(
        object, [&](const duckdb::RoleReference& reference) {
          if (reference.role != role) {
            return false;
          }
          const char deptype =
            reference.use == duckdb::RoleUse::Owner ? 'o' : 'a';
          if (reference.overload_oid) {
            if (reference.overload_oid != overload) {
              overload = reference.overload_oid;
              const auto& macro = object.Cast<duckdb::MacroCatalogEntry>();
              visitor({db->oid, kPgProcTable, overload, 0, deptype,
                       shown() && retriever.ShowsOverload(
                                    macro, *macro.FindOverload(overload))},
                      [&] {
                        return DescribeObject(context, kPgProcTable, overload,
                                              0);
                      });
            }
          } else if (!reference.column) {
            if (!named) {
              named = true;
              owned = deptype == 'o';
              visitor({db->oid, classid, object.oid, 0, deptype, shown()},
                      [&] { return DescribeObject(context, object); });
            }
          } else if (!owned && reference.column.get() != column) {
            column = reference.column.get();
            const auto attnum =
              object.type == VIEW_ENTRY
                ? ViewAttnum(context, object.Cast<duckdb::ViewCatalogEntry>(),
                             *column)
                : Attnum(object.Cast<duckdb::TableCatalogEntry>()
                           .GetColumns()
                           .GetColumn(*column));
            if (attnum) {
              visitor(
                {db->oid, classid, object.oid, attnum, 'a', shown()}, [&] {
                  return DescribeObject(context, classid, object.oid, attnum);
                });
            }
          }
          return false;
        });
    };
    database.ScanEntries(transaction, entry);
    const auto record =
      cluster.Set(DATABASE_ENTRY).Get(cluster_transaction, db->GetName());
    if (!record) {
      continue;
    }
    VisitDefaultAcls(
      context, *record,
      [&](const duckdb::DefaultAcl& row,
          duckdb::optional_ptr<duckdb::CatalogEntry> schema) {
        const char deptype = row.role == role ? 'o' : names(row.acl) ? 'a' : 0;
        if (!deptype) {
          return;
        }
        visitor({record->oid, kPgDefaultAclTable, row.oid, 0, deptype,
                 database_shown && (!schema || retriever.Shows(*schema))},
                [&] {
                  return DescribeDefaultAcl(
                    context, row,
                    schema ? std::string_view{schema->name.GetIdentifierName()}
                           : std::string_view{});
                });
      });
  }
  cluster.Set(DATABASE_ENTRY)
    .Scan(cluster_transaction, [&](duckdb::CatalogEntry& database) {
      if (const auto deptype = use(database.permissions)) {
        visitor({kInvalidOid, kPgDatabaseTable, database.oid, 0, deptype,
                 retriever.Shows(database)},
                [&] {
                  return absl::StrCat("database ",
                                      database.name.GetIdentifierName());
                });
      }
    });
  cluster.Set(TABLESPACE_ENTRY)
    .Scan(cluster_transaction, [&](duckdb::CatalogEntry& tablespace) {
      if (const auto deptype = use(tablespace.permissions)) {
        visitor(
          {kInvalidOid, kPgTablespaceTable, tablespace.oid, 0, deptype, true},
          [&] {
            return absl::StrCat("tablespace ",
                                tablespace.name.GetIdentifierName());
          });
      }
    });
}

}  // namespace sdb::pg
