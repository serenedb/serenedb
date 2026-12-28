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
#include "server/catalog/system/builtin.hpp"

namespace sdb::pg {
namespace {

SystemRows<BuiltinCollation> LoadCollations(duckdb::ClientContext&) {
  return BuiltinCollations();
}

template<char Provider>
constexpr auto kLocale = [](const BuiltinCollation& collation) {
  return collation.provider == Provider ? NonEmpty(collation.locale)
                                        : std::nullopt;
};

constexpr auto kCollation = Shape<kPgCollationSql, const BuiltinCollation>(
  Col<"oid">(&BuiltinCollation::oid), Col<"collname">(&BuiltinCollation::name),
  Col<"collnamespace">(kAlways<irs::pg::kPgCatalogSchema>),
  Col<"collowner">(kAlways<catalog::kBootstrapRole>),
  Col<"collprovider">(&BuiltinCollation::provider),
  Col<"collisdeterministic">(&BuiltinCollation::deterministic),
  Col<"collencoding">(kAlways<-1>), Col<"collcollate">(kLocale<'c'>),
  Col<"collctype">(kLocale<'c'>), Col<"colllocale">(kLocale<'i'>));

}  // namespace

constinit const SystemTable gPgCollation =
  SystemTableOf<ArrayTable<kCollation, &LoadCollations, 10>>();

}  // namespace sdb::pg
