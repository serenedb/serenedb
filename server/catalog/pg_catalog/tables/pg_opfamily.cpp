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

#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/opclasses.hpp"

using sdb::catalog::Object;

namespace sdb::pg {
namespace {

constexpr SystemIndex kOpfamilyIndexes[] = {
  {kPgOpfamilySql["oid"], SystemLookup::Object},
  {kPgOpfamilySql["opfname"], SystemLookup::Object},
  {kPgOpfamilySql["opfnamespace"], SystemLookup::Namespace},
};

class PgOpfamily final : public SystemTableScan<kPgOpfamilySql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{
    ArraySource<Opclass>{&LoadStatic<kOpclasses>, {}, {}},
    CatalogSource{
      .scope = SystemScope::Schemas,
      .kinds = kDictionaries,
      .indexes = kOpfamilyIndexes,
    }};

  static constexpr auto kOpfamilyMethod =
    Col<"opfmethod">(kAlways<kPgAmInverted>);

  static constexpr auto kBuiltin = Shape<kSql, const Opclass>(
    Col<"oid">(&Opclass::oid), kOpfamilyMethod, Col<"opfname">(&Opclass::name),
    Col<"opfnamespace">(kAlways<irs::pg::kPgCatalogSchema>),
    Col<"opfowner">(kAlways<catalog::kBootstrapRole>));

  static constexpr auto kDictionary = Shape<kSql, const Object>(
    Col<"oid">(kOid), kOpfamilyMethod, Col<"opfname">(kName),
    Col<"opfnamespace">(kSchema), Col<"opfowner">(kOwner));

  void Row(const Opclass& opclass) { Emit<kBuiltin>(opclass); }

  void Row(const Object& object, const catalog::DictionaryDefinition&) {
    Emit<kDictionary>(object);
  }
};

}  // namespace

constinit const SystemTable gPgOpfamily = SystemTableOf<PgOpfamily>();

}  // namespace sdb::pg
