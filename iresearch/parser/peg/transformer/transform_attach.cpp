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

#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/parsed_data/attach_info.hpp"
#include "iresearch/parser/parsed_data/copy_info.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/attach_statement.hpp"
#include "iresearch/parser/statement/export_statement.hpp"
#include "iresearch/parser/statement/use_statement.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

ParsedOptions OptionsOf(std::span<const GenericCopyOption> written) {
  ParsedOptions options;
  for (const auto& option : written) {
    if (option.children.size() > 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("Option ", option.name.GetIdentifierName(),
                              " can only have one argument"));
    }
    if (option.children.size() == 1 && option.children[0].IsNull()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
        ERR_MSG("NULL is not supported as a valid option for ATTACH option \"",
                option.name.GetIdentifierName(), "\""));
    }
    const bool flag = option.children.empty() && !option.expression;
    options.try_emplace(
      option.name.GetIdentifierName(),
      flag ? SharedExpression{}
           : SharedExpression{option.GetFirstChildOrExpression()});
  }
  return options;
}

}  // namespace

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformAttachStatement(
  PEGTransformer& transformer, const std::optional<bool>& or_replace,
  const std::optional<bool>& if_not_exists, const bool& database_keyword,
  std::unique_ptr<ParsedExpression> path, const std::optional<Identifier>& name,
  const std::optional<std::vector<GenericCopyOption>>& options) {
  if (or_replace && if_not_exists) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("Cannot specify both OR REPLACE and IF NOT EXISTS "
                            "at the same time"));
  }
  if (!name) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("ATTACH needs a name"),
                    ERR_HINT("Write ATTACH ", path->ToString(), " AS name."));
  }
  AttachInfo info{.name = *name, .path = std::move(path)};
  if (options) {
    info.options = OptionsOf(*options);
  }
  info.on_conflict = or_replace ? OnCreateConflict::REPLACE_ON_CONFLICT
                     : if_not_exists ? OnCreateConflict::IGNORE_ON_CONFLICT
                                     : OnCreateConflict::ERROR_ON_CONFLICT;
  return std::make_unique<AttachStatement>(std::move(info));
}

Identifier PEGTransformerFactory::TransformAttachAlias(
  PEGTransformer& transformer, const Identifier& name) {
  return name;
}

std::vector<GenericCopyOption> PEGTransformerFactory::TransformAttachOptions(
  PEGTransformer& transformer, const std::vector<GenericCopyOption>& options) {
  return options;
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformDatabasePath(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> path) {
  return path;
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformDetachStatement(
  PEGTransformer& transformer, const bool& database_keyword,
  const std::optional<bool>& if_exists, const Identifier& name) {
  return std::make_unique<DetachStatement>(
    DetachInfo{.name = name, .if_exists = if_exists.value_or(false)});
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformUseStatement(
  PEGTransformer& transformer, const QualifiedName& target) {
  if (!target.place.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("Expected \"USE database\" or \"USE database.schema\""));
  }
  const bool with_schema = !target.schema.empty();
  return std::make_unique<UseStatement>(
    with_schema ? QualifiedName::SchemaFromParts(target.Parts()) : target,
    with_schema);
}

QualifiedName PEGTransformerFactory::TransformUseSchema(
  PEGTransformer& transformer, const Identifier& place, const Identifier& schema,
  const std::optional<std::vector<Identifier>>& rest) {
  std::vector parts{place, schema};
  if (rest) {
    parts.append_range(*rest);
  }
  return QualifiedName::FromParts(std::move(parts));
}

QualifiedName PEGTransformerFactory::TransformUsePlace(
  PEGTransformer& transformer, std::string name) {
  RequireName(name);
  return QualifiedName{Identifier{std::move(name)}};
}

Identifier PEGTransformerFactory::TransformDotIdentifier(
  PEGTransformer& transformer, const Identifier& name) {
  return name;
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformExportStatement(
  PEGTransformer& transformer, const std::optional<QualifiedName>& database,
  std::string directory,
  const std::optional<std::vector<GenericCopyOption>>& options) {
  auto info = std::make_unique<CopyInfo>();
  info->file_path = std::move(directory);
  info->format = "csv";
  if (options) {
    for (const auto& option : *options) {
      if (option.name == "format") {
        if (option.expression || option.children.empty()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_SYNTAX_ERROR),
            ERR_MSG("Unsupported parameter type for FORMAT: expected e.g. "
                    "FORMAT 'csv', 'parquet'"));
        }
        info->format =
          absl::AsciiStrToLower(option.children[0].GetValue<std::string>());
        info->is_format_auto_detected = false;
      } else if (option.expression) {
        info->parsed_options[option.name] = option.expression->Copy();
      } else {
        info->options[option.name] = option.children;
      }
    }
  }
  auto result = std::make_unique<ExportStatement>(std::move(info));
  if (database) {
    result->database = *database;
  }
  return result;
}

QualifiedName PEGTransformerFactory::TransformExportSource(
  PEGTransformer& transformer, const QualifiedName& name) {
  return name;
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformImportStatement(
  PEGTransformer& transformer, std::string directory) {
  return std::make_unique<ImportStatement>(std::move(directory));
}

}  // namespace duckdb
