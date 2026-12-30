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

#include "server/catalog/definition/print.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/scan_function.hpp"

using sdb::catalog::Kind;
using sdb::catalog::Object;

namespace sdb::pg {
namespace {

constexpr Kind kWithRules[] = {Kind::View, Kind::SystemTable};

constexpr SystemIndex kRewriteIndexes[] = {
  {kPgRewriteSql["oid"], SystemLookup::Object},
  {kPgRewriteSql["ev_class"], SystemLookup::Object},
};

constexpr std::tuple kReturnRule{
  Col<"rulename">([](const auto&) { return std::string_view{"_RETURN"}; }),
  Col<"ev_class">(kOid),
  Col<"ev_type">(kAlways<'1'>),
  Col<"ev_enabled">(kAlways<'O'>),
  Col<"is_instead">(kAlways<true>),
  Col<"ev_qual">([](const auto&) { return std::string_view{"<>"}; }),
};

class PgRewrite final : public SystemTableScan<kPgRewriteSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Schemas,
    .kinds = kWithRules,
    .indexes = kRewriteIndexes,
    .builtin = true,
  }};

  static constexpr auto kRule = Shape<kSql, const Object>(
    kReturnRule, Col<"oid">([](const auto& view) {
      return view.template As<catalog::ViewDefinition>().rule;
    }),
    Col<"ev_action">([](const auto& view, SystemScan& scan) {
      return scan.PrinterForReader().ViewQuery(view);
    }));

  static constexpr auto kNativeRule = Shape<kSql, const Object>(
    kReturnRule, Col<"oid">([](const auto& view) {
      return TableOf(view.template As<catalog::SystemTableDefinition>())
        .Sql()
        .rule;
    }));

  void Row(const Object& object, const catalog::ViewDefinition&) {
    Emit<kRule>(object);
  }

  void Row(const Object& object,
           const catalog::SystemTableDefinition& definition) {
    if (TableOf(definition).Sql().relkind == 'v') {
      Emit<kNativeRule>(object);
    }
  }
};

}  // namespace

constinit const SystemTable gPgRewrite = SystemTableOf<PgRewrite>();

}  // namespace sdb::pg
