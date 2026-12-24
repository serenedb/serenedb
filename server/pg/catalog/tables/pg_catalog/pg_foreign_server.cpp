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

#include <absl/strings/str_cat.h>

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/source.h"
#include "pg/catalog/tables/tables.h"

using sdb::catalog::Kind;
using sdb::catalog::Object;
using sdb::catalog::ServerDefinition;

namespace sdb::pg {
namespace {

constexpr Kind kServers[] = {Kind::Server};

constexpr SystemIndex kForeignServerIndexes[] = {
  {kPgForeignServerSql["oid"], SystemLookup::Object},
  {kPgForeignServerSql["srvname"], SystemLookup::Object},
};

std::optional<std::vector<std::string>> Options(const Object& server) {
  const auto& kind = catalog::SourceKindOf(server);
  std::vector<std::string> options;
  for (const auto& [name, value] : server.As<ServerDefinition>().options) {
    const auto* option = catalog::FindSourceOption(kind, name);
    if (!option || !option->password) {
      options.push_back(absl::StrCat(name, "=", value.ToString()));
    }
  }
  return NonEmpty(std::move(options));
}

class PgForeignServer final : public SystemTableScan<kPgForeignServerSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr bool kSuperuserOnly = true;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Instance,
    .kinds = kServers,
    .indexes = kForeignServerIndexes,
  }};

  static constexpr auto kServer = Shape<kSql, const Object>(
    Col<"oid">(kOid), Col<"srvname">(kName), Col<"srvowner">(kOwner),
    Col<"srvfdw">([](const auto& server) {
      return server.template As<ServerDefinition>().wrapper;
    }),
    Col<"srvtype">([](const auto& server) {
      return NonEmpty<std::string_view>(
        server.template As<ServerDefinition>().type);
    }),
    Col<"srvversion">([](const auto& server) {
      return NonEmpty<std::string_view>(
        server.template As<ServerDefinition>().version);
    }),
    Col<"srvacl">(kAcl), Col<"srvoptions">(&Options));

  void Row(const Object& object, const ServerDefinition&) {
    Emit<kServer>(object);
  }
};

}  // namespace

constinit const SystemTable gPgForeignServer = SystemTableOf<PgForeignServer>();

}  // namespace sdb::pg
