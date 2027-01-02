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

#include "server/parser/info/create_subscription.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/info/alter_object.hpp"
#include "server/parser/peg/transformer/transformer.hpp"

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
PEGTransformerFactory::TransformCreateSubscriptionInfo(
  PEGTransformer& transformer, const Identifier& name, std::string connection,
  const std::vector<Identifier>& publications,
  const std::optional<ParsedOptions>& options) {
  auto info = std::make_unique<CreateSubscriptionInfo>();
  info->name = name;
  info->connection = std::move(connection);
  info->publications = IdentifiersToStrings(publications);
  info->options = OptionsOf(options);
  return info;
}

std::unique_ptr<AlterSubscriptionInfo>
PEGTransformerFactory::TransformSubscriptionPublication(
  PEGTransformer& transformer, const AlterSubscriptionInfo::Action& action,
  const std::vector<Identifier>& publications,
  const std::optional<ParsedOptions>& options) {
  auto info = Alter(action);
  info->publications = IdentifiersToStrings(publications);
  info->options = OptionsOf(options);
  return info;
}

std::unique_ptr<AlterSubscriptionInfo>
PEGTransformerFactory::TransformSubscriptionRefresh(
  PEGTransformer& transformer, const std::optional<ParsedOptions>& options) {
  auto info = Alter(Action::RefreshPublication);
  info->options = OptionsOf(options);
  return info;
}

std::unique_ptr<AlterSubscriptionInfo>
PEGTransformerFactory::TransformSubscriptionSkip(PEGTransformer& transformer,
                                                 OptionClause option) {
  auto info = Alter(Action::Skip);
  info->options =
    OptionsOf(TransformOptionList(transformer, {{std::move(option)}}));
  return info;
}

std::unique_ptr<AlterSubscriptionInfo>
PEGTransformerFactory::TransformSubscriptionOptions(PEGTransformer& transformer,
                                                    ParsedOptions options) {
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
