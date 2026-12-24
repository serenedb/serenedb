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

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include "iresearch/parser/parsed_data/create_secret_info.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

std::unique_ptr<CreateInfo> PEGTransformerFactory::TransformCreateSecretStmt(
  PEGTransformer& transformer, const std::optional<bool>& if_not_exists,
  const std::optional<Identifier>& name,
  const std::vector<GenericCopyOption>& options) {
  auto info = std::make_unique<CreateSecretInfo>();
  if (if_not_exists) {
    info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
  }
  for (const auto& option : options) {
    const auto key = absl::AsciiStrToLower(option.name.GetIdentifierName());
    auto value = option.GetFirstChildOrExpression();
    if (key == "scope") {
      info->scope = std::move(value);
    } else if (key == "type") {
      info->type = std::move(value);
    } else if (key == "provider") {
      info->provider = std::move(value);
    } else {
      info->options.try_emplace(key, std::move(value));
    }
  }
  if (name) {
    info->name = *name;
    return info;
  }
  if (!info->type) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("Failed to create secret - secret must have a type defined"));
  }
  const auto type = ConstantText(*info->type);
  if (type.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("Can not combine a non-constant expression for the secret type "
              "with a default-named secret. Either provide an explicit secret "
              "name or use a constant expression for the secret type."));
  }
  info->name =
    Identifier{absl::StrCat("__default_", absl::AsciiStrToLower(type))};
  return info;
}

Identifier PEGTransformerFactory::TransformSecretName(
  PEGTransformer& transformer, const Identifier& name) {
  return name;
}

}  // namespace duckdb
