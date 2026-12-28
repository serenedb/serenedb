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

#include <string_view>

#include "server/catalog/system/array_table.hpp"

using sdb::catalog::Object;

namespace sdb::pg {
namespace {

constexpr SystemIndex kOpclassIndexes[] = {
  {kPgOpclassSql["oid"], SystemLookup::Object},
  {kPgOpclassSql["opcname"], SystemLookup::Object},
  {kPgOpclassSql["opcnamespace"], SystemLookup::Namespace},
};

struct Opclass {
  duckdb::idx_t oid;
  std::string_view name;
  int64_t type;
};

constexpr std::array kOpclasses{
  Opclass{kPgOpclassIvf, catalog::kIvfKeyMethod, irs::pg::kFloat4Array},
  Opclass{kPgOpclassHnsw, catalog::kHnswKeyMethod, irs::pg::kFloat4Array},
  Opclass{kPgOpclassIncluded, catalog::kIncludedKeyMethod, irs::pg::kAny},
};

class PgOpclass final : public SystemTableScan<kPgOpclassSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{
    ArraySource<Opclass>{&LoadStatic<kOpclasses>, {}, {}},
    CatalogSource{
      .scope = SystemScope::Schemas,
      .kinds = kDictionaries,
      .indexes = kOpclassIndexes,
    }};

  static constexpr auto kOpclassMethod =
    Col<"opcmethod">(kAlways<kPgAmInverted>);

  static constexpr auto kBuiltin = Shape<kSql, const Opclass>(
    Col<"oid">(&Opclass::oid), kOpclassMethod, Col<"opcname">(&Opclass::name),
    Col<"opcnamespace">(kAlways<irs::pg::kPgCatalogSchema>),
    Col<"opcowner">(kAlways<catalog::kBootstrapRole>),
    Col<"opcintype">(&Opclass::type));

  static constexpr auto kDictionary = Shape<kSql, const Object>(
    Col<"oid">(kOid), kOpclassMethod, Col<"opcname">(kName),
    Col<"opcnamespace">(kSchema), Col<"opcowner">(kOwner),
    Col<"opcintype">(kAlways<irs::pg::kText>));

  void Row(const Opclass& opclass) { Emit<kBuiltin>(opclass); }

  void Row(const Object& object, const catalog::DictionaryDefinition&) {
    Emit<kDictionary>(object);
  }
};

}  // namespace

constinit const SystemTable gPgOpclass = SystemTableOf<PgOpclass>();

}  // namespace sdb::pg
