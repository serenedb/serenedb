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

#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/parsed_data/create_job_info.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/explain_statement.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

[[noreturn]] void Refuse(std::string_view reason) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                  ERR_MSG("CREATE JOB ", reason));
}

}  // namespace

std::unique_ptr<CreateInfo> PEGTransformerFactory::TransformCreateJobStmt(
  PEGTransformer& transformer, const std::optional<bool>& if_not_exists,
  const QualifiedName& name, ParsedSchedule schedule,
  const std::optional<bool>& suspended, JobBodyClause body) {
  auto info = std::make_unique<CreateJobInfo>();
  info->name = name;
  if (if_not_exists) {
    info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
  }
  info->schedule = std::move(schedule);
  info->suspended = suspended.value_or(false);
  info->script = std::move(body.script);
  info->quoted = body.quoted;
  return info;
}

JobBodyClause PEGTransformerFactory::TransformJobStatement(
  PEGTransformer& transformer, std::unique_ptr<SQLStatement> statement,
  optional_idx location) {
  transformer.PivotEntryCheck("job");
  if (transformer.ParamCount() > 0) {
    Refuse("cannot have parameters");
  }
  const auto& run = statement->type == StatementType::EXPLAIN_STATEMENT
                      ? *statement->Cast<ExplainStatement>().stmt
                      : *statement;
  if (run.type == StatementType::TRANSACTION_STATEMENT) {
    Refuse("body cannot be a transaction statement");
  }
  const auto& tokens = transformer.token_iterator;
  auto last = tokens.Position() - 1;
  while (tokens.GetToken(last).type == TokenType::TERMINATOR ||
         tokens.GetToken(last).type == TokenType::END_OF_INPUT) {
    --last;
  }
  auto first = last;
  while (tokens.GetToken(first).offset != location.GetIndex()) {
    --first;
  }
  const auto* begin = tokens.GetToken(first).text.data();
  const auto& end = tokens.GetToken(last).text;
  return {.script = {begin, end.data() + end.size()}};
}

JobBodyClause PEGTransformerFactory::TransformJobScript(
  PEGTransformer& transformer, std::string script) {
  Parser parser{transformer.options};
  parser.ParseQuery(script);
  if (parser.statements.empty()) {
    Refuse("body cannot be empty");
  }
  if (absl::c_any_of(parser.statements, [](const auto& statement) {
        return !statement->named_param_map.empty();
      })) {
    Refuse("cannot have parameters");
  }
  return {.script = std::move(script), .quoted = true};
}

ParsedSchedule PEGTransformerFactory::TransformJobEvery(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> interval,
  std::optional<std::unique_ptr<ParsedExpression>> offset,
  std::optional<std::unique_ptr<ParsedExpression>> randomize,
  const std::optional<bool>& concurrent) {
  ParsedSchedule schedule{.interval = std::move(interval)};
  if (offset) {
    schedule.offset = std::move(*offset);
  }
  if (randomize) {
    schedule.randomize = std::move(*randomize);
  }
  schedule.concurrent = concurrent.value_or(false);
  return schedule;
}

ParsedSchedule PEGTransformerFactory::TransformJobAfter(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> interval,
  std::optional<std::unique_ptr<ParsedExpression>> randomize) {
  ParsedSchedule schedule{.interval = std::move(interval)};
  if (randomize) {
    schedule.randomize = std::move(*randomize);
  }
  schedule.kind = JobScheduleKind::AFTER;
  return schedule;
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformJobIntervalShort(
  PEGTransformer& transformer,
  std::vector<std::unique_ptr<ParsedExpression>> units) {
  transformer.AddDepth(units.size() - 1);
  auto result = std::move(units.front());
  for (size_t i = 1; i != units.size(); ++i) {
    std::vector<std::unique_ptr<ParsedExpression>> children;
    children.push_back(std::move(result));
    children.push_back(std::move(units[i]));
    auto sum =
      std::make_unique<FunctionExpression>(Identifier{"+"}, std::move(children));
    sum->IsOperatorMutable() = true;
    result = std::move(sum);
  }
  return result;
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformJobIntervalUnit(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> number,
  const DatePartSpecifier& interval) {
  return TransformIntervalLiteral(transformer, std::move(number), interval);
}

bool PEGTransformerFactory::TransformJobConcurrent(
  PEGTransformer& transformer) {
  return true;
}

bool PEGTransformerFactory::TransformJobSuspended(PEGTransformer& transformer) {
  return true;
}

}  // namespace duckdb
