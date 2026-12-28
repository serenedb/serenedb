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

#include "server/catalog/names.hpp"
#include "server/catalog/system/acl.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/session/connection_context.hpp"

using sdb::catalog::Kind;
using sdb::catalog::Object;

namespace sdb::pg {
namespace {

constexpr Kind kWrappers[] = {Kind::Wrapper};

constexpr SystemIndex kWrapperIndexes[] = {
  {kPgForeignDataWrapperSql["oid"], SystemLookup::Object},
  {kPgForeignDataWrapperSql["fdwname"], SystemLookup::Object},
};

class PgForeignDataWrapper final
  : public SystemTableScan<kPgForeignDataWrapperSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr duckdb::idx_t kRows = std::size(kForeignDataWrappers);

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Instance,
    .kinds = kWrappers,
    .indexes = kWrapperIndexes,
    .builtin = true,
  }};

  static constexpr auto kWrapper = Shape<kSql, const Object>(
    Col<"oid">(kOid), Col<"fdwname">(kName), Col<"fdwowner">(kOwner),
    Col<"fdwacl">([](const auto& wrapper, SystemScan& scan) -> SystemAcl {
      const auto& stored =
        ConnectionContext::Get(scan.Context()).View().Stored();
      const auto name = catalog::WrapperGrantsName(wrapper.header.oid);
      const auto& grants = stored.Find(stored.Find(
        catalog::NameView{0, catalog::NameSet::WrapperGrants, name}));
      return grants ? GrantsOf(*grants) : std::nullopt;
    }));

  void Row(const Object& object, const catalog::WrapperDefinition&) {
    Emit<kWrapper>(object);
  }
};

}  // namespace

constinit const SystemTable gPgForeignDataWrapper =
  SystemTableOf<PgForeignDataWrapper>();

}  // namespace sdb::pg
