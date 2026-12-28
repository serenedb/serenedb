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

#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "server/catalog/system/array_table.hpp"
#include "server/network/auth/hba.hpp"

namespace sdb::pg {
namespace {

using HbaRule = network::pg::hba::RenderedRule;

struct HbaRows {
  std::shared_ptr<const network::pg::hba::Ruleset> ruleset =
    network::pg::hba::GetHbaRuleset();
  std::vector<HbaRule> rows = network::pg::hba::RenderHbaRules(*ruleset);
};

SystemRows<HbaRule> LoadHbaRules(duckdb::ClientContext&) {
  auto holder = std::make_shared<const HbaRows>();
  const std::span<const HbaRule> rows = holder->rows;
  return {rows, std::move(holder)};
}

constexpr auto kRule = Shape<kPgHbaFileRulesSql, const HbaRule>(
  Col<"rule_number">(&HbaRule::rule_number),
  Col<"file_name">([](const auto& rule) {
    return NonEmpty<std::string_view>(rule.file_name);
  }),
  Col<"line_number">([](const auto& rule) {
    return rule.line_number == 0 ? std::nullopt
                                 : std::optional<uint32_t>{rule.line_number};
  }),
  Col<"type">(&HbaRule::type), Col<"database">(&HbaRule::databases),
  Col<"user_name">(&HbaRule::roles), Col<"address">([](const auto& rule) {
    return NonEmpty<std::string_view>(rule.address);
  }),
  Col<"netmask">(
    [](const auto& rule) { return NonEmpty<std::string_view>(rule.netmask); }),
  Col<"auth_method">(&HbaRule::auth_method),
  Col<"options">(
    [](const auto& rule) { return NonEmpty(std::span{rule.options}); }));

}  // namespace

constinit const SystemTable gPgHbaFileRules =
  SystemTableOf<ArrayTable<kRule, &LoadHbaRules>>();

}  // namespace sdb::pg
