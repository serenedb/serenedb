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

#include "pg/catalog/engine/system_table.h"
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

SystemRows<duckdb::Identifier> LoadSettings(SystemScan&) {
  static const auto names = [] {
    auto result = duckdb::DBConfig::GetOptionNames();
    absl::c_sort(result, duckdb::AnyCaseNameLess{});
    return result;
  }();
  return std::span<const duckdb::Identifier>{names};
}

constexpr ArrayKey<duckdb::Identifier> kKeys[] = {
  {kPgShowAllSettingsSql["name"], SortedBy<duckdb::Identifier, std::identity{},
                                           void, duckdb::AnyCaseNameLess>},
};

struct Setting {
  duckdb::ClientContext& context;
  const duckdb::Identifier& name;
  const duckdb::ConfigurationOption& option;
  mutable std::optional<std::optional<std::string>> boot;
  mutable std::optional<duckdb::Value> current;
  mutable std::optional<std::optional<std::string>> displayed;
  mutable bool session = false;

  const std::optional<std::string>& Boot() const {
    if (!boot) {
      duckdb::Value initial;
      duckdb::DBConfig::TryGetDefaultValue(&option, initial);
      boot.emplace(Display(context, initial));
    }
    return *boot;
  }

  const duckdb::Value& Current() const {
    if (!current) {
      auto& value = current.emplace();
      if (option.get_setting) {
        value = option.get_setting(context);
      } else if (auto lookup = context.TryGetCurrentSetting(name, value)) {
        session = lookup.GetScope() == duckdb::SettingScope::LOCAL;
      }
    }
    return *current;
  }

  const std::optional<std::string>& Displayed() const {
    if (!displayed) {
      displayed.emplace(Display(context, Current()));
    }
    return *displayed;
  }

  bool Session() const {
    Current();
    return session;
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
    Col<"short_desc">(
      [](const auto& row) { return std::string_view{row.option.description}; }),
    Col<"source">([](const auto& row) {
      return std::string_view{row.Session() ? "session" : "default"};
    }),
    Col<"pending_restart">([](const auto&) { return false; }),
    Col<"setting">(
      [](const auto& row) -> const auto& { return row.Displayed(); }),
    Col<"boot_val">([](const auto& row) -> const auto& { return row.Boot(); }),
    Col<"reset_val">([](const auto& row) -> const auto& { return row.Boot(); }),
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
    Col<"vartype">([](const auto& row) {
      return VarType(
        duckdb::DBConfig::ParseLogicalType(row.option.parameter_type));
    }));

  void Row(const duckdb::Identifier& name) {
    auto& context = Context();
    const auto option = duckdb::DBConfig::GetOptionByName(name);
    if (!option || option->is_debug || option->is_deprecated ||
        !duckdb::Settings::IsVisible(context, Role(), name)) {
      return;
    }
    Emit<kSetting>({.context = context, .name = name, .option = *option});
  }
};

}  // namespace

SystemTable gPgShowAllSettings = SystemTableOf<PgShowAllSettings>();

}  // namespace sdb::pg
