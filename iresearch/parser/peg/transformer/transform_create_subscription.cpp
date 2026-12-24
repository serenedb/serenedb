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

#include <absl/strings/match.h>

#include "iresearch/parser/parsed_data/alter_object_info.hpp"
#include "iresearch/parser/parsed_data/create_subscription_info.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

using Action = AlterSubscriptionInfo::Action;

sdb::catalog::Options OptionsOf(const std::optional<ParsedOptions>& options) {
  if (!options) {
    return {};
  }
  auto values = PEGTransformerFactory::ValuesOf(*options);
  for (auto& [name, value] : values) {
    if (value.IsNull()) {
      value = Value{"none"};
    }
  }
  return values;
}

std::unique_ptr<AlterSubscriptionInfo> Alter(Action action) {
  auto info = std::make_unique<AlterSubscriptionInfo>();
  info->action = action;
  return info;
}

}  // namespace

std::unique_ptr<CreateInfo>
PEGTransformerFactory::TransformCreateSubscriptionStmt(
  PEGTransformer& transformer, const Identifier& name,
  std::string connection, const std::vector<Identifier>& publications,
  const std::optional<ParsedOptions>& options) {
  auto info = std::make_unique<CreateSubscriptionInfo>();
  info->name = name;
  info->connection = std::move(connection);
  info->publications = IdentifiersToStrings(publications);
  info->options = OptionsOf(options);
  return info;
}

std::unique_ptr<AlterInfo>
PEGTransformerFactory::TransformAlterSubscriptionStmt(
  PEGTransformer& transformer, const QualifiedName& name,
  std::unique_ptr<AlterInfo> action) {
  action->Cast<AlterSubscriptionInfo>().target =
    TargetOf(ObjectType::Subscription, false, name);
  return action;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformSubscriptionEnable(
  PEGTransformer& transformer) {
  return Alter(Action::Enable);
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformSubscriptionDisable(
  PEGTransformer& transformer) {
  return Alter(Action::Disable);
}

std::unique_ptr<AlterInfo>
PEGTransformerFactory::TransformSubscriptionConnection(
  PEGTransformer& transformer, std::string connection) {
  auto info = Alter(Action::SetConnection);
  info->connection = std::move(connection);
  return info;
}

std::unique_ptr<AlterInfo>
PEGTransformerFactory::TransformSubscriptionPublication(
  PEGTransformer& transformer, std::string_view change,
  const std::vector<Identifier>& publications,
  const std::optional<ParsedOptions>& options) {
  auto info =
    Alter(absl::EqualsIgnoreCase(change, "SET")   ? Action::SetPublication
          : absl::EqualsIgnoreCase(change, "ADD") ? Action::AddPublication
                                                  : Action::DropPublication);
  info->publications = IdentifiersToStrings(publications);
  info->options = OptionsOf(options);
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformSubscriptionRefresh(
  PEGTransformer& transformer, const std::optional<ParsedOptions>& options) {
  auto info = Alter(Action::RefreshPublication);
  info->options = OptionsOf(options);
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformSubscriptionSkip(
  PEGTransformer& transformer, std::pair<Identifier, SharedExpression> option) {
  std::vector<std::pair<Identifier, SharedExpression>> options;
  options.push_back(std::move(option));
  auto info = Alter(Action::Skip);
  info->options =
    OptionsOf(TransformRelOptionList(transformer, std::move(options)));
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformSubscriptionOptions(
  PEGTransformer& transformer, ParsedOptions options) {
  auto info = Alter(Action::SetOptions);
  info->options = OptionsOf(std::move(options));
  return info;
}

std::unique_ptr<CreateInfo>
PEGTransformerFactory::TransformCreatePublicationStmt(
  PEGTransformer& transformer, ParseResult& parse_result) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("CREATE PUBLICATION is not supported by SereneDB yet"));
}

}  // namespace duckdb
