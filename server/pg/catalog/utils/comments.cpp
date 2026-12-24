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

#include "pg/catalog/utils/comments.h"

#include <absl/algorithm/container.h>

#include <tuple>

#include "catalog/privileges.h"
#include "catalog/search_path.h"
#include "pg/catalog/engine/builtin_functions.h"
#include "pg/catalog/oids.h"

using sdb::catalog::Kind;

namespace sdb::pg {
namespace {

constexpr BuiltinDescription kDescriptions[] = {
#include "pg/catalog/generated/builtin_descriptions.gen.inc"
};

constexpr auto kLess = [](const BuiltinDescription& a,
                          const BuiltinDescription& b) {
  return std::tie(a.classid, a.objid) < std::tie(b.classid, b.objid);
};

static_assert(absl::c_is_sorted(kDescriptions, kLess));

}  // namespace

std::span<const BuiltinDescription> BuiltinDescriptions() {
  return kDescriptions;
}

bool IsListed(const BuiltinDescription& description) {
  return static_cast<duckdb::idx_t>(description.classid) != kPgProcTable ||
         BuiltinFunctions::Get().Find(
           static_cast<duckdb::idx_t>(description.objid));
}

std::string_view FindBuiltinDescription(uint64_t classid, uint64_t objid) {
  if (objid >= irs::pg::kMinSystem) {
    return {};
  }
  const BuiltinDescription asked{static_cast<int32_t>(classid),
                                 static_cast<int32_t>(objid),
                                 {}};
  const auto it = absl::c_lower_bound(kDescriptions, asked, kLess);
  return it != std::end(kDescriptions) && !kLess(asked, *it) && IsListed(*it)
           ? it->text
           : std::string_view{};
}

duckdb::idx_t ClassOf(Kind kind) noexcept {
  switch (kind) {
    case Kind::SystemTable:
      return kPgClassTable;
    case Kind::Trigger:
      return kPgTriggerTable;
    case Kind::DefaultPrivileges:
      return kPgDefaultAclTable;
    case Kind::Membership:
      return kPgAuthMembersTable;
    case Kind::Collation:
      return kPgCollationTable;
    case Kind::Language:
      return kPgLanguageTable;
    case Kind::AccessMethod:
      return kPgAmTable;
    default:
      return catalog::RightsOf(kind).pg_class;
  }
}

std::string_view CommentOf(const catalog::Object& object) noexcept {
  const auto& header = object.header;
  if (header.comment.empty() && header.kind == Kind::Schema &&
      header.name == catalog::kPublicSchema) {
    return "standard public schema";
  }
  return header.comment;
}

std::string_view CommentOf(const catalog::Object& object,
                           catalog::Oid part) noexcept {
  const auto& parts = object.header.parts;
  const auto it = absl::c_find_if(
    parts, [&](const catalog::Part& each) { return each.oid == part; });
  return part == 0 || it == parts.end() ? std::string_view{} : it->comment;
}

}  // namespace sdb::pg
