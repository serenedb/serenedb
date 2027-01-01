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

#include "server/catalog/system/sizes.hpp"

#include <string_view>

#include "server/catalog/kind.hpp"
#include "server/catalog/version.hpp"
#include "server/storage/store.hpp"

using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::Object;
using sdb::catalog::ObjectPtr;
using sdb::catalog::Oid;

namespace sdb::pg {

uint64_t RelationBytes(const Object& relation) {
  const auto kind = relation.header.kind;
  return relation.running && (kind == Kind::Table || kind == Kind::Index)
           ? relation.RunningAs<search::Store>().ByteSize()
           : 0;
}

uint64_t IndexesBytes(const catalog::CatalogView& view, Oid relation) {
  uint64_t bytes = 0;
  view.VersionOf(relation).ForEachIndex(
    relation, [&](const Object& index) { bytes += RelationBytes(index); });
  return bytes;
}

uint64_t SchemaBytes(const catalog::CatalogView& view, Oid schema) {
  uint64_t bytes = 0;
  view.ForEachIn(schema, NameSet::Relations,
                 [&](std::string_view, const ObjectPtr& relation) {
                   bytes += RelationBytes(*relation);
                 });
  return bytes;
}

uint64_t DatabaseBytes(const catalog::CatalogView& view, Oid database) {
  uint64_t bytes = 0;
  view.ForEachIn(database, NameSet::Schemas,
                 [&](std::string_view, const ObjectPtr& schema) {
                   bytes += SchemaBytes(view, schema->header.oid);
                 });
  return bytes;
}

}  // namespace sdb::pg
