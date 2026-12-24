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

#include <iresearch/main/client_context.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/main/settings.hpp>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "pg/catalog/tables/tables.h"

namespace sdb::pg {
namespace {

std::string_view VarType(const duckdb::LogicalType& type) {
  if (type.id() == duckdb::LogicalTypeId::BOOLEAN) {
    return "bool";
  }
  if (type.IsIntegral()) {
    return "integer";
  }
  if (type.IsNumeric()) {
    return "real";
  }
  return "string";
}

std::optional<std::string> Display(duckdb::ClientContext& context,
                                   const duckdb::Value& value) {
  if (value.IsNull()) {
    return std::nullopt;
  }
  return duckdb::Settings::FormatDisplayValue(context, value).ToString();
}

SystemRows<duckdb::Identifier> LoadSettings(duckdb::ClientContext&) {
  static const auto kNames = duckdb::RuntimeConfig::GetOptionNames();
  return std::span<const duckdb::Identifier>{kNames};
}

void FindNamed(const SystemRows<duckdb::Identifier>& rows,
               const SystemFilter& filter,
               std::vector<const duckdb::Identifier*>& picked) {
  for (const auto& name : rows.Rows()) {
    if (absl::c_linear_search(*filter.texts.keys, name.GetIdentifierName())) {
      picked.push_back(&name);
    }
  }
}

constexpr ArrayKey<duckdb::Identifier> kKeys[] = {
  {kPgShowAllSettingsSql["name"], FindNamed},
};

struct Setting {
  duckdb::ClientContext& context;
  const catalog::RunScope* scope;
  const duckdb::Identifier& name;
  const duckdb::ConfigurationOption& option;
  mutable std::optional<duckdb::Value> current;
  mutable duckdb::SettingScope found_in = duckdb::SettingScope::INVALID;

  const duckdb::Value& Current() const {
    if (!current) {
      found_in =
        duckdb::Settings::Read(context, scope, option, current.emplace()).scope;
    }
    return *current;
  }

  bool IsOfSession() const {
    const auto& value = Current();
    return found_in == duckdb::SettingScope::LOCAL &&
           (option.IsGeneric() ||
            !duckdb::Value::NotDistinctFrom(
              value, duckdb::Settings::ResetValue(context, option)));
  }
};

class PgShowAllSettings final : public SystemTableScan<kPgShowAllSettingsSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr SystemColumnKey kColumnKeys[] = {
    {kSql["name"], SystemKey::Unique},
  };

  static constexpr std::tuple kSources{
    ArraySource<duckdb::Identifier>{&LoadSettings, kKeys, {}}};

  static constexpr auto kSetting = Shape<kSql, const Setting>(
    Col<"name">([](const auto& row) -> const auto& { return row.name; }),
    Col<"short_desc">([](const auto& row) { return row.option.description; }),
    Col<"source">([](const auto& row) {
      return std::string_view{row.IsOfSession() ? "session" : "default"};
    }),
    Col<"pending_restart">(kAlways<false>), Col<"setting">([](const auto& row) {
      return Display(row.context, row.Current());
    }),
    Col<"boot_val">([](const auto& row) {
      return Display(row.context,
                     duckdb::Settings::StartValue(row.context, row.option));
    }),
    Col<"reset_val">([](const auto& row) {
      return Display(row.context,
                     duckdb::Settings::ResetValue(row.context, row.option));
    }),
    Col<"category">(
      [](const auto&) { return std::string_view{"Customized Options"}; }),
    Col<"context">([](const auto& row) {
      switch (row.option.access.context) {
        case duckdb::SettingContext::USER:
          return std::string_view{"user"};
        case duckdb::SettingContext::SUPERUSER:
          return std::string_view{"superuser"};
        case duckdb::SettingContext::INTERNAL:
          return std::string_view{"internal"};
      }
      SDB_UNREACHABLE();
    }),
    Col<"vartype">([](const auto& row) { return VarType(row.option.type); }));

  void Row(const duckdb::Identifier& name) {
    const auto* option = duckdb::RuntimeConfig::GetOptionByName(name);
    if (!option || option->is_debug || option->is_deprecated ||
        !duckdb::Settings::IsVisible(Role(), name)) {
      return;
    }
    Emit<kSetting>({
      .context = Context(),
      .scope = Scope(),
      .name = name,
      .option = *option,
    });
  }
};

}  // namespace

constinit const SystemTable gPgShowAllSettings =
  SystemTableOf<PgShowAllSettings>();

}  // namespace sdb::pg
