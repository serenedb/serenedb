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

#include <absl/algorithm/container.h>

#include <iresearch/pg/types/logical.hpp>
#include <optional>
#include <string_view>

#include "catalog/builtin.h"
#include "catalog/kind.h"
#include "pg/catalog/functions/functions.h"
#include "pg/catalog/oids.h"
#include "pg/catalog/utils/columns.h"
#include "pg/catalog/utils/comments.h"
#include "pg/catalog/utils/lookup.h"

using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::Oid;

namespace sdb::pg {
namespace {

struct Described {
  duckdb::idx_t classid = 0;
  std::string_view text;
};

constexpr bool IsShared(Kind kind) noexcept {
  return kind == Kind::Database || kind == Kind::Role ||
         kind == Kind::Tablespace;
}

Described Describe(const Session& session, uint64_t oid, bool shared) {
  const auto* object = FindShownOwner(session, oid);
  if (!object || IsShared(object->header.kind) != shared) {
    return {};
  }
  if (object->header.oid == oid) {
    return {.classid = ClassOf(object->header.kind),
            .text = CommentOf(*object)};
  }
  const auto part = static_cast<Oid>(oid);
  return {.classid =
            KeyOfIndex(*object, part) ? kPgClassTable : kPgConstraintTable,
          .text = CommentOf(*object, part)};
}

template<bool Shared>
std::optional<std::string_view> DescriptionIn(const Session& session,
                                              uint64_t oid,
                                              std::string_view catalog) {
  const auto* table =
    catalog::Builtins::Get().Find(NameSet::Relations, catalog);
  if (!table) {
    return std::nullopt;
  }
  const duckdb::idx_t classid = table->header.oid;
  if (const auto text = FindBuiltinDescription(classid, oid); !text.empty()) {
    return text;
  }
  const auto described = Describe(session, oid, Shared);
  return described.classid == classid ? NonEmpty(described.text) : std::nullopt;
}

std::optional<std::string_view> Description(const Session& session,
                                            uint64_t oid) {
  if (const auto described = Describe(session, oid, false);
      described.classid != 0 && !described.text.empty()) {
    return described.text;
  }
  const auto builtin = BuiltinDescriptions();
  const auto it =
    absl::c_find_if(builtin, [&](const BuiltinDescription& description) {
      return static_cast<uint64_t>(description.objid) == oid &&
             IsListed(description);
    });
  return it == builtin.end() ? std::nullopt : std::optional{it->text};
}

std::optional<std::string_view> ColumnDescription(const Session& session,
                                                  uint64_t oid,
                                                  int32_t column) {
  const auto relation = FindRelation(session, oid);
  if (!relation) {
    return std::nullopt;
  }
  const auto& object = *relation.object;
  if (column == 0) {
    return NonEmpty(relation.key ? CommentOf(object, relation.key->index)
                                 : CommentOf(object));
  }
  if (object.header.parts.empty()) {
    return std::nullopt;
  }
  const auto attribute = FindAttribute(session, relation, column);
  return attribute ? NonEmpty(CommentOf(object, *attribute)) : std::nullopt;
}

}  // namespace

void RegisterDescriptionFunctions(duckdb::BuiltinFunctions& loader) {
  const auto oid = irs::pg::OID();
  const auto text = duckdb::LogicalType::VARCHAR;
  const auto int4 = duckdb::LogicalType::INTEGER;
  RegisterScalars(
    loader, {
              {"obj_description", Scalar<&Description>({oid}, text)},
              {"obj_description",
               Scalar<&DescriptionIn<false>>({oid, text}, text)},
              {"shobj_description",
               Scalar<&DescriptionIn<true>>({oid, text}, text)},
              {"col_description",
               Scalar<&ColumnDescription>({oid, int4}, text)},
            });
}

}  // namespace sdb::pg
