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

#include "server/catalog/system/session.hpp"

#include <absl/algorithm/container.h>

#include "server/catalog/catalog.hpp"
#include "server/catalog/entry_retriever.hpp"
#include "server/catalog/search_path.hpp"
#include "server/catalog/permissions.hpp"
#include "server/session/client_data.hpp"
#include "server/catalog/static_strings.hpp"

#include "server/catalog/store/catalog.hpp"
#include "server/catalog/system/oids.hpp"
#include "server/catalog/system/lookup.hpp"

namespace sdb::pg {

Session MakeSession(
  duckdb::ClientContext* context, duckdb::optional_idx caller,
  duckdb::optional_ptr<const std::vector<duckdb::CatalogSearchEntry>>
    body_search_path) {
  Session session{
    .context = context,
    .role = context ? duckdb::Role(*context, caller) : duckdb::RoleAccess{},
    .database =
      context ? catalog::DefaultSereneDBCatalog(*context).get() : nullptr,
    .transaction = std::nullopt,
    .search_path = {},
    .temporary = std::nullopt,
    .reg_out = {},
    .reg_out_texts = {},
    .reg_out_recent = {},
    .usable_schemas = {},
    .schema_views = {}};
  if (!context) {
    return session;
  }
  if (session.database) {
    session.transaction.emplace(
      session.database->GetCatalogTransaction(*context));
  }
  const auto added = [&](std::string_view name) {
    return absl::c_any_of(
      session.search_path,
      [&](const SessionSchema& schema) { return schema.name == name; });
  };
  if (session.database) {
    duckdb::CatalogEntryRetriever retriever{*context, session.role};
    if (body_search_path) {
      retriever.ReplaceSearchPath(*body_search_path);
    }
    retriever.VisitSearchSchemas([&](const duckdb::Identifier& identifier,
                                     duckdb::SchemaCatalogEntry& schema) {
      const auto& name = identifier.GetIdentifierName();
      if (!added(name)) {
        session.search_path.emplace_back(name, &schema,
                                         static_cast<bool>(FindSystemObject(
                                           irs::pg::kSystemNamespaces, name)));
      }
    });
  }
  if (!added(irs::StaticStrings::kPgCatalogSchema)) {
    session.search_path.emplace(
      session.search_path.begin(),
      std::string{irs::StaticStrings::kPgCatalogSchema},
      session.database
        ? session.database->GetSchema(
            duckdb::NoCheck, *session.transaction,
            duckdb::Identifier{irs::StaticStrings::kPgCatalogSchema},
            duckdb::OnEntryNotFound::RETURN_NULL)
        : nullptr,
      true);
  }
  auto& temporary =
    duckdb::ClientData::Get(*context).temporary_objects->GetCatalog();
  const auto transaction = temporary.GetCatalogTransaction(*context);
  auto schema = temporary.GetSchema(transaction, *temporary.GetDefaultSchema(),
                                    duckdb::OnEntryNotFound::RETURN_NULL);
  SDB_ASSERT(schema);
  for (const auto type : kRelationSets) {
    schema->Cast<catalog::Schema>().Set(type).Scan(
      transaction, [&](duckdb::CatalogEntry& entry) {
        if (!entry.internal && !session.temporary) {
          session.temporary.emplace(transaction, *schema);
        }
      });
  }
  return session;
}

}  // namespace sdb::pg
