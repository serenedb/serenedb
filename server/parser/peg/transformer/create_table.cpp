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
#include <absl/functional/overload.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/strip.h>

#include <iterator>
#include <ranges>
#include <span>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/names.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/comparison.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/type.hpp"
#include "server/parser/info/create_secret.hpp"
#include "server/parser/peg/transformer/transformer.hpp"
#include "server/parser/statement/create.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/unbound_type.hpp"

namespace duckdb {
namespace {

using sdb::catalog::Kind;
using ConstraintType = sdb::catalog::Constraint::Type;

bool CanReplace(Kind kind) noexcept {
  switch (kind) {
    case Kind::Table:
    case Kind::View:
    case Kind::Function:
    case Kind::Sequence:
    case Kind::Type:
    case Kind::Index:
    case Kind::Trigger:
    case Kind::Schema:
    case Kind::Job:
    case Kind::Secret:
      return true;
    default:
      return false;
  }
}

bool CanBeTemporary(Kind kind) noexcept {
  switch (kind) {
    case Kind::Table:
    case Kind::View:
    case Kind::Function:
    case Kind::Sequence:
    case Kind::Type:
    case Kind::Dictionary:
    case Kind::Job:
    case Kind::Secret:
      return true;
    default:
      return false;
  }
}

std::string PluralOf(Kind kind) {
  auto noun = sdb::catalog::NounOf(kind);
  if (absl::ConsumeSuffix(&noun, "y")) {
    return absl::StrCat(noun, "ies");
  }
  return absl::StrCat(noun, noun.ends_with('x') ? "es" : "s");
}

ParsedConstraint KeyOf(ConstraintType type,
                       std::span<const std::string> columns,
                       std::optional<ConstraintCheckMode> check_mode) {
  return {
    .type = type,
    .check_mode = check_mode.value_or(ConstraintCheckMode::DEFAULT),
    .columns = {columns.begin(), columns.end()},
  };
}

uint8_t CompressionLevelOf(
  std::span<const std::unique_ptr<ParsedExpression>> options) {
  uint8_t level = 0;
  for (const auto& option : options) {
    const auto* comparison =
      option->GetExpressionType() == ExpressionType::COMPARE_EQUAL
        ? &downCast<ComparisonExpression>(*option)
        : nullptr;
    if (!comparison ||
        comparison->Left().GetExpressionClass() !=
          ExpressionClass::COLUMN_REF ||
        comparison->Right().GetExpressionClass() != ExpressionClass::CONSTANT) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("Compression option must be written as name = value, got '",
                option->ToString(), "'"));
    }
    const auto& name = downCast<ColumnRefExpression>(comparison->Left())
                         .GetColumnName()
                         .GetIdentifierName();
    if (name != "compression_level") {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("Unknown compression option '", name,
                              "', expected compression_level"));
    }
    if (level != 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("Compression option compression_level is specified more than "
                "once"));
    }
    const auto value =
      downCast<ConstantExpression>(comparison->Right()).GetLiteral().ToValue();
    if (!value.type().IsIntegral()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("compression_level must be an integer, got '",
                              value.ToString(), "'"));
    }
    const auto given = value.GetValue<int64_t>();
    if (given < 1 || given > 255) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("compression_level must be between 1 and 255, got ", given));
    }
    level = static_cast<uint8_t>(given);
  }
  return level;
}

std::optional<LogicalType> TypeOfSerial(const ParsedExpression& type) {
  if (type.GetExpressionClass() != ExpressionClass::TYPE) {
    return std::nullopt;
  }
  const auto& written = downCast<TypeExpression>(type);
  if (written.GetQualifiedName().IsQualified()) {
    return std::nullopt;
  }
  const auto& name = written.GetTypeName().GetIdentifierName();
  if (name == "serial" || name == "serial4") {
    return LogicalType::INTEGER;
  }
  if (name == "bigserial" || name == "serial8") {
    return LogicalType::BIGINT;
  }
  if (name == "smallserial" || name == "serial2") {
    return LogicalType::SMALLINT;
  }
  const auto& children = written.GetChildren();
  if ((name == "list" || name == "array") && !children.empty() &&
      TypeOfSerial(*children.front())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("array of serial is not implemented"));
  }
  return std::nullopt;
}

void Take(ColumnWithClauses& result, ColumnClause clause, bool& explicit_null,
          bool& two_defaults, bool& two_identities, bool& has_collation) {
  auto& column = result.column;
  const bool generated = column.IsGenerated();
  std::visit(
    absl::Overload{
      [&](NullClause) { explicit_null = true; },
      [&](DefaultClause& value) {
        if (generated) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_SYNTAX_ERROR),
            ERR_MSG("both default and generation expression specified for "
                    "column \"",
                    column.name, "\""));
        }
        two_defaults = two_defaults || column.value;
        column.value = std::move(value.value);
        column.content = sdb::catalog::Column::Content::Default;
      },
      [&](const CollationClause& collation) {
        if (std::exchange(has_collation, true)) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                          ERR_MSG("multiple COLLATE clauses not allowed"));
        }
        if (generated) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("Collations are not supported on generated columns"));
        }
        column.type =
          PEGTransformerFactory::WithCollation(column.type, collation.name);
      },
      [&](const CompressionClause& compression) {
        if (compression.type == CompressionType::COMPRESSION_AUTO) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_SYNTAX_ERROR),
            ERR_MSG("Unrecognized option for column compression, expected "
                    "none, uncompressed, rle, dictionary, pfor, bitpacking, "
                    "fsst, zstd, alp, alprd or roaring"));
        }
        column.compression = compression.type;
        column.compression_level = compression.level;
      },
      [&](ParsedConstraint& constraint) {
        constraint.columns = {column.name};
        result.constraints.push_back(std::move(constraint));
      },
      [&](ParsedIdentity& identity) {
        if (generated) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_SYNTAX_ERROR),
            ERR_MSG("both identity and generation expression specified for "
                    "column \"",
                    column.name, "\""));
        }
        two_identities = two_identities || column.identity;
        column.identity = std::move(identity);
      },
    },
    clause);
}

ColumnWithClauses MakeColumn(Identifier name,
                             const std::optional<LogicalType>& type,
                             std::optional<GeneratedClause> generated,
                             std::optional<std::vector<ColumnClause>> clauses) {
  if (!type && !generated) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("Column ", SQLQuotedIdentifier::ToString(name),
              " must have a type or be defined as a GENERATED column."));
  }
  ColumnWithClauses result;
  auto& column = result.column;
  column.name = std::move(name);
  column.type = type.value_or(LogicalType::ANY);
  if (type) {
    if (auto serial = TypeOfSerial(*UnboundType::GetTypeExpression(*type))) {
      column.type = *std::move(serial);
      column.serial = true;
    }
  }
  if (generated) {
    column.value = std::move(generated->value);
    column.content = generated->content;
  }
  bool explicit_null = false;
  bool two_defaults = false;
  bool two_identities = false;
  bool has_collation = false;
  if (clauses) {
    for (auto& clause : *clauses) {
      Take(result, std::move(clause), explicit_null, two_defaults,
           two_identities, has_collation);
    }
  }
  two_defaults |= column.serial && column.value;
  const bool default_and_identity =
    column.identity && (column.serial || column.value);
  const bool null_and_not_null =
    explicit_null &&
    (column.serial || column.identity ||
     absl::c_any_of(result.constraints, [](const auto& constraint) {
       return constraint.type == ConstraintType::NotNull ||
              constraint.type == ConstraintType::Primary;
     }));
  if (null_and_not_null || two_defaults || two_identities ||
      default_and_identity) {
    result.conflict = absl::StrCat(
      null_and_not_null      ? "conflicting NULL/NOT NULL declarations"
      : two_defaults         ? "multiple default values specified"
      : default_and_identity ? "both default and identity specified"
                             : "multiple identity specifications",
      " for column \"", column.name.GetIdentifierName(), "\"");
  }
  return result;
}

std::vector<LikePart> LikePartsOf(std::string_view name) {
  const auto word = absl::AsciiStrToUpper(name);
  std::vector<LikePart> parts;
  for (const auto& [part_name, part] : kLikeParts) {
    if (word == "ALL" || word == part_name) {
      parts.push_back(part);
    }
  }
  if (parts.empty() && word != "STATISTICS" && word != "STORAGE") {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("unrecognized LIKE option \"", name, "\""));
  }
  return parts;
}

std::unique_ptr<CreateTableInfo> NewTable(
  std::optional<PartitionAndSort> partition_and_sort,
  std::optional<ParsedOptions> options) {
  auto info = std::make_unique<CreateTableInfo>();
  if (partition_and_sort) {
    info->partition = std::move(partition_and_sort->partition);
    info->sort = std::move(partition_and_sort->sort);
  }
  if (options) {
    info->options = std::move(*options);
  }
  return info;
}

}  // namespace

void PEGTransformerFactory::CheckConflict(std::string_view conflict,
                                          const Identifier& table) {
  if (!conflict.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG(conflict, " of table \"", table.GetIdentifierName(), "\""));
  }
}

LogicalType PEGTransformerFactory::WithCollation(const LogicalType& type,
                                                 std::string_view collation) {
  auto collated = TypeExpression::FromLogicalType(type);
  auto modifier = ConstantExpression::String(std::string{collation});
  modifier->SetAlias("collation");
  collated->GetChildren().push_back(std::move(modifier));
  return UnboundType::Of(std::move(collated));
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCreateStatement(
  PEGTransformer& transformer, const std::optional<bool>& or_replace,
  const std::optional<bool>& persistent, std::unique_ptr<CreateInfo> info) {
  if (or_replace) {
    if (info->on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("Cannot specify both OR REPLACE and IF NOT EXISTS within "
                "single create statement"));
    }
    if (!CanReplace(info->kind)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("CREATE OR REPLACE is not supported for ",
                              PluralOf(info->kind)));
    }
    info->on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
  }
  if (persistent && *persistent) {
    if (info->kind != Kind::Secret) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("PERSISTENT is only supported for CREATE SECRET"));
    }
    downCast<CreateSecretInfo>(*info).persistent = true;
  } else if (persistent) {
    if (!CanBeTemporary(info->kind)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Temporary ", PluralOf(info->kind), " are not supported"));
    }
    info->temporary = true;
  }
  return std::make_unique<CreateStatement>(std::move(info));
}

bool PEGTransformerFactory::TransformPersistentKeyword(PEGTransformer&) {
  return true;
}

bool PEGTransformerFactory::TransformTemporaryKeyword(PEGTransformer&) {
  return false;
}

bool PEGTransformerFactory::TransformOrReplace(PEGTransformer&) { return true; }

bool PEGTransformerFactory::TransformIfNotExists(PEGTransformer&) {
  return true;
}

std::unique_ptr<CreateInfo> PEGTransformerFactory::TransformCreateTableStmt(
  PEGTransformer& transformer, const std::optional<bool>& if_not_exists,
  const QualifiedName& name, TableClause definition,
  const std::optional<OnCommit>& on_commit,
  const std::optional<Identifier>& tablespace) {
  CheckConflict(definition.conflict, name.name);
  auto info = std::move(definition.info);
  info->name = name;
  if (if_not_exists) {
    info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
  }
  if (on_commit) {
    info->on_commit = *on_commit;
  }
  if (tablespace) {
    info->tablespace = *tablespace;
  }
  return info;
}

TableClause PEGTransformerFactory::TransformCreateTableAs(
  PEGTransformer& transformer,
  const std::optional<std::vector<Identifier>>& columns,
  std::optional<PartitionAndSort> partition_and_sort,
  std::optional<ParsedOptions> options,
  const std::optional<OnCommit>& on_commit,
  const std::optional<Identifier>& tablespace,
  std::unique_ptr<SQLStatement> statement,
  const std::optional<bool>& with_data) {
  if (statement->type != StatementType::SELECT_STATEMENT) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("CREATE TABLE AS requires a SELECT clause"));
  }
  auto info = NewTable(std::move(partition_and_sort), std::move(options));
  if (columns) {
    info->columns.reserve(columns->size());
    for (const auto& column : *columns) {
      info->columns.push_back({.name = column, .type = LogicalType::ANY});
    }
  }
  info->on_commit = on_commit.value_or(OnCommit::PreserveRows);
  if (tablespace) {
    info->tablespace = *tablespace;
  }
  info->query = std::move(downCast<SelectStatement>(*statement).node);
  info->with_data = with_data.value_or(true);
  return {.info = std::move(info)};
}

bool PEGTransformerFactory::TransformWithDataOnly(PEGTransformer&) {
  return true;
}

bool PEGTransformerFactory::TransformWithNoData(PEGTransformer&) {
  return false;
}

TableClause PEGTransformerFactory::TransformCreateColumnList(
  PEGTransformer& transformer,
  std::optional<std::vector<TableElement>> elements,
  std::optional<PartitionAndSort> partition_and_sort,
  std::optional<ParsedOptions> options) {
  TableClause result{
    .info = NewTable(std::move(partition_and_sort), std::move(options)),
  };
  auto& info = result.info;
  if (elements) {
    for (auto& element : *elements) {
      std::visit(absl::Overload{
                   [&](ColumnWithClauses& column) {
                     if (result.conflict.empty()) {
                       result.conflict = std::move(column.conflict);
                     }
                     info->columns.push_back(std::move(column.column));
                     info->constraints.append_range(
                       std::views::as_rvalue(column.constraints));
                   },
                   [&](ParsedConstraint& constraint) {
                     info->constraints.push_back(std::move(constraint));
                   },
                   [&](LikeClause& like) {
                     like.position = info->columns.size();
                     info->likes.push_back(std::move(like));
                   },
                 },
                 element);
    }
  }
  return result;
}

TableElement PEGTransformerFactory::TransformCreateTableColumnDefinition(
  PEGTransformer&, ColumnWithClauses column) {
  return column;
}

TableElement PEGTransformerFactory::TransformCreateTableConstraint(
  PEGTransformer&, ParsedConstraint constraint) {
  return constraint;
}

TableElement PEGTransformerFactory::TransformCreateTableLike(
  PEGTransformer&, const QualifiedName& table,
  const std::optional<std::vector<LikeOption>>& options) {
  LikeClause like{.table = table};
  if (options) {
    for (const auto& option : *options) {
      for (const auto part : option.parts) {
        like.*part = option.included;
      }
    }
  }
  return like;
}

LikeOption PEGTransformerFactory::TransformIncludedPart(
  PEGTransformer&, const std::string& name) {
  return {.parts = LikePartsOf(name)};
}

LikeOption PEGTransformerFactory::TransformExcludedPart(
  PEGTransformer&, const std::string& name) {
  return {.parts = LikePartsOf(name), .included = false};
}

ColumnWithClauses PEGTransformerFactory::TransformColumnDefinition(
  PEGTransformer&, const Identifier& name,
  const std::optional<LogicalType>& type,
  std::optional<GeneratedClause> generated,
  std::optional<std::vector<ColumnClause>> clauses) {
  return MakeColumn(name, type, std::move(generated), std::move(clauses));
}

ColumnWithClauses PEGTransformerFactory::TransformAddColumnEntry(
  PEGTransformer&, const std::vector<std::string>& path,
  const std::optional<LogicalType>& type,
  std::optional<GeneratedClause> generated,
  std::optional<std::vector<ColumnClause>> clauses) {
  auto names = StringsToIdentifiers(path);
  auto name = std::move(names.back());
  names.pop_back();
  auto column =
    MakeColumn(std::move(name), type, std::move(generated), std::move(clauses));
  column.parent = std::move(names);
  return column;
}

GeneratedClause PEGTransformerFactory::TransformGeneratedColumn(
  PEGTransformer&, const std::optional<bool>& always,
  std::unique_ptr<ParsedExpression> expression,
  const std::optional<bool>& stored) {
  using enum sdb::catalog::Column::Content;
  return {.value = std::move(expression),
          .content = stored.value_or(false) ? Stored : Virtual};
}

bool PEGTransformerFactory::TransformGeneratedAlways(PEGTransformer&) {
  return true;
}

bool PEGTransformerFactory::TransformGeneratedByDefault(PEGTransformer&) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_SYNTAX_ERROR),
    ERR_MSG("for a generated column, GENERATED ALWAYS must be specified"));
}

bool PEGTransformerFactory::TransformVirtualGeneratedColumn(PEGTransformer&) {
  return false;
}

bool PEGTransformerFactory::TransformStoredGeneratedColumn(PEGTransformer&) {
  return true;
}

ColumnClause PEGTransformerFactory::TransformNamedColumnConstraint(
  PEGTransformer&, const Identifier& name, ColumnClause clause) {
  if (auto* constraint = std::get_if<ParsedConstraint>(&clause)) {
    constraint->name = name;
  }
  return clause;
}

ColumnClause PEGTransformerFactory::TransformNullConstraint(PEGTransformer&) {
  return NullClause{};
}

ColumnClause PEGTransformerFactory::TransformNotNullConstraint(
  PEGTransformer&) {
  return ParsedConstraint{.type = ConstraintType::NotNull};
}

ColumnClause PEGTransformerFactory::TransformUniqueConstraint(
  PEGTransformer&, const std::optional<ConstraintCheckMode>& check_mode) {
  return KeyOf(ConstraintType::Unique, {}, check_mode);
}

ColumnClause PEGTransformerFactory::TransformPrimaryKeyConstraint(
  PEGTransformer&, const std::optional<ConstraintCheckMode>& check_mode) {
  return KeyOf(ConstraintType::Primary, {}, check_mode);
}

ConstraintCheckMode PEGTransformerFactory::TransformImmediateConstraint(
  PEGTransformer&) {
  return ConstraintCheckMode::IMMEDIATE;
}

ConstraintCheckMode PEGTransformerFactory::TransformDeferredConstraint(
  PEGTransformer&) {
  return ConstraintCheckMode::DEFERRED;
}

ConstraintCheckMode PEGTransformerFactory::TransformConstraintAttributes(
  PEGTransformer&, const std::vector<ConstraintAttribute>& attributes) {
  std::optional<bool> deferrable;
  std::optional<bool> deferred;
  const auto set = [](std::optional<bool>& known, bool value) {
    if (known.value_or(value) != value) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("conflicting constraint properties"));
    }
    known = value;
  };
  for (const auto attribute : attributes) {
    switch (attribute) {
      case ConstraintAttribute::Deferrable:
        set(deferrable, true);
        break;
      case ConstraintAttribute::NotDeferrable:
        set(deferrable, false);
        break;
      case ConstraintAttribute::InitiallyDeferred:
        set(deferred, true);
        break;
      case ConstraintAttribute::InitiallyImmediate:
        set(deferred, false);
        break;
    }
  }
  if (deferred.value_or(false)) {
    if (!deferrable.value_or(true)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("constraint declared INITIALLY DEFERRED must be "
                              "DEFERRABLE"));
    }
    return ConstraintCheckMode::DEFERRED;
  }
  return deferrable.value_or(false) ? ConstraintCheckMode::DEFERRABLE
                                    : ConstraintCheckMode::DEFAULT;
}

ConstraintAttribute PEGTransformerFactory::TransformDeferrableAttribute(
  PEGTransformer&) {
  return ConstraintAttribute::Deferrable;
}

ConstraintAttribute PEGTransformerFactory::TransformNotDeferrableAttribute(
  PEGTransformer&) {
  return ConstraintAttribute::NotDeferrable;
}

ConstraintAttribute PEGTransformerFactory::TransformInitiallyDeferred(
  PEGTransformer&) {
  return ConstraintAttribute::InitiallyDeferred;
}

ConstraintAttribute PEGTransformerFactory::TransformInitiallyImmediate(
  PEGTransformer&) {
  return ConstraintAttribute::InitiallyImmediate;
}

ColumnClause PEGTransformerFactory::TransformDefaultValue(
  PEGTransformer&, std::unique_ptr<ParsedExpression> value) {
  return DefaultClause{.value = std::move(value)};
}

ColumnClause PEGTransformerFactory::TransformCheckConstraint(
  PEGTransformer&, std::unique_ptr<ParsedExpression> check) {
  ParsedConstraint constraint{.type = ConstraintType::Check};
  constraint.check = std::move(check);
  return constraint;
}

ColumnClause PEGTransformerFactory::TransformForeignKeyConstraint(
  PEGTransformer&, std::unique_ptr<BaseTableRef> table,
  const std::optional<std::vector<std::string>>& columns,
  const std::optional<bool>& key_actions,
  const std::optional<ConstraintCheckMode>& check_mode) {
  ParsedConstraint constraint{
    .type = ConstraintType::Foreign,
    .check_mode = check_mode.value_or(ConstraintCheckMode::DEFAULT),
  };
  constraint.referenced_table = table->GetQualifiedName();
  if (columns) {
    constraint.referenced_columns = StringsToIdentifiers(*columns);
  }
  return constraint;
}

ColumnClause PEGTransformerFactory::TransformColumnCollation(
  PEGTransformer&, const std::vector<std::string>& name) {
  const bool in_pg_catalog = name.size() == 2 && name[0] == "pg_catalog";
  return CollationClause{.name =
                           in_pg_catalog ? name[1] : absl::StrJoin(name, ".")};
}

ColumnClause PEGTransformerFactory::TransformIdentityConstraint(
  PEGTransformer&, const bool& always, std::optional<ParsedIdentity> options) {
  auto identity = std::move(options).value_or(ParsedIdentity{});
  identity.kind =
    always ? ParsedIdentity::Kind::Always : ParsedIdentity::Kind::ByDefault;
  return identity;
}

bool PEGTransformerFactory::TransformIdentityAlways(PEGTransformer&) {
  return true;
}

bool PEGTransformerFactory::TransformIdentityByDefault(PEGTransformer&) {
  return false;
}

ParsedIdentity PEGTransformerFactory::TransformIdentityOptions(
  PEGTransformer&, std::vector<ParsedIdentity> options) {
  ParsedIdentity identity;
  for (auto& option : options) {
    if (!option.sequence.name.empty()) {
      if (!identity.sequence.name.empty()) {
        ThrowRedundantOptions();
      }
      identity.sequence = std::move(option.sequence);
    }
    Merge(identity.options, option.options);
  }
  if (identity.options.type || identity.options.owned_by) {
    ThrowRedundantOptions();
  }
  return identity;
}

ParsedIdentity PEGTransformerFactory::TransformIdentitySequenceName(
  PEGTransformer&, const QualifiedName& name) {
  return {.sequence = name};
}

ParsedIdentity PEGTransformerFactory::TransformIdentitySequenceOption(
  PEGTransformer&, const SequenceOptions& option) {
  return {.options = option};
}

ColumnClause PEGTransformerFactory::TransformColumnCompression(
  PEGTransformer&, const CompressionClause& compression) {
  return compression;
}

CompressionClause PEGTransformerFactory::TransformCompressionCodec(
  PEGTransformer&, const Identifier& name,
  std::optional<std::vector<std::unique_ptr<ParsedExpression>>> options) {
  CompressionClause clause;
  clause.type = EnumFromString<CompressionType>(
    absl::AsciiStrToLower(name.GetIdentifierName()));
  if (options) {
    clause.level = CompressionLevelOf(*options);
  }
  return clause;
}

bool PEGTransformerFactory::TransformUpdateFirstKeyActions(
  PEGTransformer&, const bool&, const std::optional<bool>&) {
  return true;
}

bool PEGTransformerFactory::TransformDeleteFirstKeyActions(
  PEGTransformer&, const bool&, const std::optional<bool>&) {
  return true;
}

bool PEGTransformerFactory::TransformSupportedKeyAction(PEGTransformer&) {
  return true;
}

bool PEGTransformerFactory::TransformUnsupportedKeyAction(PEGTransformer&) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("FOREIGN KEY constraints cannot use CASCADE, SET "
                          "NULL or SET DEFAULT"));
}

ParsedConstraint PEGTransformerFactory::TransformTopLevelConstraint(
  PEGTransformer&, const std::optional<Identifier>& name,
  ParsedConstraint constraint) {
  if (name) {
    constraint.name = *name;
  }
  return constraint;
}

ParsedConstraint PEGTransformerFactory::TransformTopCheckConstraint(
  PEGTransformer&, ColumnClause check) {
  return std::get<ParsedConstraint>(std::move(check));
}

ParsedConstraint PEGTransformerFactory::TransformTopPrimaryKeyConstraint(
  PEGTransformer&, const std::vector<std::string>& columns,
  const std::optional<ConstraintCheckMode>& check_mode) {
  return KeyOf(ConstraintType::Primary, columns, check_mode);
}

ParsedConstraint PEGTransformerFactory::TransformTopUniqueConstraint(
  PEGTransformer&, const std::vector<std::string>& columns,
  const std::optional<ConstraintCheckMode>& check_mode) {
  return KeyOf(ConstraintType::Unique, columns, check_mode);
}

ParsedConstraint PEGTransformerFactory::TransformTopForeignKeyConstraint(
  PEGTransformer&, const std::vector<std::string>& columns,
  ColumnClause foreign_key) {
  auto constraint = std::get<ParsedConstraint>(std::move(foreign_key));
  constraint.columns = StringsToIdentifiers(columns);
  return constraint;
}

std::vector<std::string> PEGTransformerFactory::TransformColumnIdList(
  PEGTransformer&, const std::vector<Identifier>& columns) {
  return IdentifiersToStrings(columns);
}

OnCommit PEGTransformerFactory::TransformPreserveRows(PEGTransformer&) {
  return OnCommit::PreserveRows;
}

OnCommit PEGTransformerFactory::TransformDeleteRows(PEGTransformer&) {
  return OnCommit::DeleteRows;
}

OnCommit PEGTransformerFactory::TransformDropAtCommit(PEGTransformer&) {
  return OnCommit::Drop;
}

std::vector<SharedExpression> PEGTransformerFactory::TransformPartitionOptions(
  PEGTransformer&, std::vector<std::unique_ptr<ParsedExpression>> keys) {
  return {std::make_move_iterator(keys.begin()),
          std::make_move_iterator(keys.end())};
}

std::vector<ParsedSortKey> PEGTransformerFactory::SortKeysOf(
  std::vector<OrderByNode> orders) {
  std::vector<ParsedSortKey> keys;
  keys.reserve(orders.size());
  for (auto& order : orders) {
    keys.push_back({.expression = std::move(order.expression),
                    .order = order.type,
                    .nulls = order.null_order});
  }
  return keys;
}

std::vector<ParsedSortKey> PEGTransformerFactory::TransformSortedOptions(
  PEGTransformer&, std::vector<OrderByNode> orders) {
  return SortKeysOf(std::move(orders));
}

PartitionAndSort PEGTransformerFactory::TransformPartitionOptSortedOptions(
  PEGTransformer&, std::vector<SharedExpression> partition,
  std::optional<std::vector<ParsedSortKey>> sort) {
  return {.partition = std::move(partition),
          .sort = sort ? std::move(*sort) : std::vector<ParsedSortKey>{}};
}

PartitionAndSort PEGTransformerFactory::TransformSortedOptPartitionOptions(
  PEGTransformer&, std::vector<ParsedSortKey> sort,
  std::optional<std::vector<SharedExpression>> partition) {
  return {.partition =
            partition ? std::move(*partition) : std::vector<SharedExpression>{},
          .sort = std::move(sort)};
}

QualifiedName PEGTransformerFactory::TransformIdentifierOrStringLiteral(
  PEGTransformer&, std::string name) {
  RequireName(name);
  return QualifiedName{Identifier{std::move(name)}};
}

Identifier PEGTransformerFactory::TransformColLabelIdentifier(
  PEGTransformer&, std::string label) {
  return Identifier{std::move(label)};
}

Identifier PEGTransformerFactory::TransformStringLiteralIdentifier(
  PEGTransformer&, std::string literal) {
  RequireName(literal);
  return Identifier{std::move(literal)};
}

std::vector<std::string> PEGTransformerFactory::TransformDottedIdentifier(
  PEGTransformer&, const Identifier& name,
  const std::optional<std::vector<std::string>>& labels) {
  std::vector<std::string> parts;
  parts.reserve(labels ? labels->size() + 1 : 1);
  parts.push_back(name.GetIdentifierName());
  if (labels) {
    parts.append_range(*labels);
  }
  return parts;
}

}  // namespace duckdb
