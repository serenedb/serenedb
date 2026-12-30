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
#include "server/parser/statement/cursor.hpp"

#include <absl/strings/str_cat.h>

#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/peg/transformer/transformer.hpp"

namespace duckdb {

std::string DeclareCursorStatement::ToString() const {
  return absl::StrCat(
    "DECLARE ", SQLIdentifier::ToString(name), binary ? " BINARY" : "",
    scroll == CursorScroll::Any       ? " SCROLL"
    : scroll == CursorScroll::Forward ? " NO SCROLL"
                                      : "",
    " CURSOR", hold ? " WITH HOLD" : "", " FOR ", select->ToString(), ";");
}

std::string FetchStatement::ToString() const {
  const auto direction = [&] -> std::string_view {
    switch (target.direction) {
      case FetchDirection::Forward:
        return "FORWARD ";
      case FetchDirection::Backward:
        return "BACKWARD ";
      case FetchDirection::Absolute:
        return "ABSOLUTE ";
      case FetchDirection::Relative:
        return "RELATIVE ";
    }
  }();
  return absl::StrCat(
    moves ? "MOVE " : "FETCH ", direction,
    target.count == FetchTarget::kAll ? "ALL" : absl::StrCat(target.count),
    " FROM ", SQLIdentifier::ToString(cursor), ";");
}

std::string CloseCursorStatement::ToString() const {
  return absl::StrCat(
    "CLOSE ", cursor.empty() ? "ALL" : SQLIdentifier::ToString(cursor), ";");
}

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformDeclareCursorStatement(
  PEGTransformer& transformer, const Identifier& name,
  const std::optional<std::vector<CursorOption>>& options,
  const std::optional<bool>& hold, std::unique_ptr<SelectStatement> select) {
  if (select->node->WritesInWith()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("DECLARE CURSOR must not contain data-modifying "
                            "statements in WITH"));
  }
  auto statement = std::make_unique<DeclareCursorStatement>();
  statement->name = name;
  statement->select = std::move(select);
  statement->hold = hold.value_or(false);
  bool insensitive = false;
  bool asensitive = false;
  const auto set_scroll = [&](CursorScroll scroll) {
    if (statement->scroll != CursorScroll::Default &&
        statement->scroll != scroll) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_CURSOR_DEFINITION),
                      ERR_MSG("cannot specify both SCROLL and NO SCROLL"));
    }
    statement->scroll = scroll;
  };
  if (options) {
    for (const auto option : *options) {
      switch (option) {
        case CursorOption::Binary:
          statement->binary = true;
          break;
        case CursorOption::Insensitive:
          insensitive = true;
          break;
        case CursorOption::Asensitive:
          asensitive = true;
          break;
        case CursorOption::NoScroll:
          set_scroll(CursorScroll::Forward);
          break;
        case CursorOption::Scroll:
          set_scroll(CursorScroll::Any);
          break;
      }
    }
  }
  if (insensitive && asensitive) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_CURSOR_DEFINITION),
                    ERR_MSG("cannot specify both ASENSITIVE and INSENSITIVE"));
  }
  return statement;
}

CursorOption PEGTransformerFactory::TransformCursorBinary(PEGTransformer&) {
  return CursorOption::Binary;
}

CursorOption PEGTransformerFactory::TransformCursorInsensitive(
  PEGTransformer&) {
  return CursorOption::Insensitive;
}

CursorOption PEGTransformerFactory::TransformCursorAsensitive(PEGTransformer&) {
  return CursorOption::Asensitive;
}

CursorOption PEGTransformerFactory::TransformCursorNoScroll(PEGTransformer&) {
  return CursorOption::NoScroll;
}

CursorOption PEGTransformerFactory::TransformCursorScroll(PEGTransformer&) {
  return CursorOption::Scroll;
}

bool PEGTransformerFactory::TransformWithHold(PEGTransformer&) { return true; }

bool PEGTransformerFactory::TransformWithoutHold(PEGTransformer&) {
  return false;
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformFetchStatement(
  PEGTransformer& transformer, const bool& moves, FetchArguments arguments) {
  auto statement = std::make_unique<FetchStatement>();
  statement->target = arguments.target;
  statement->cursor = std::move(arguments.cursor);
  statement->moves = moves;
  return statement;
}

bool PEGTransformerFactory::TransformFetchKeyword(PEGTransformer&) {
  return false;
}

bool PEGTransformerFactory::TransformMoveKeyword(PEGTransformer&) {
  return true;
}

FetchArguments PEGTransformerFactory::TransformFetchWithTarget(
  PEGTransformer&, const FetchTarget& target,
  const std::optional<std::string>& from, const Identifier& cursor) {
  return {.target = target, .cursor = cursor};
}

FetchArguments PEGTransformerFactory::TransformFetchNextRow(
  PEGTransformer&, const std::optional<std::string>& from,
  const Identifier& cursor) {
  return {.cursor = cursor};
}

FetchTarget PEGTransformerFactory::TransformFetchNext(PEGTransformer&) {
  return {};
}

FetchTarget PEGTransformerFactory::TransformFetchPrior(PEGTransformer&) {
  return {.direction = FetchDirection::Backward};
}

FetchTarget PEGTransformerFactory::TransformFetchFirst(PEGTransformer&) {
  return {.direction = FetchDirection::Absolute};
}

FetchTarget PEGTransformerFactory::TransformFetchLast(PEGTransformer&) {
  return {.direction = FetchDirection::Absolute, .count = -1};
}

FetchTarget PEGTransformerFactory::TransformFetchAbsolute(
  PEGTransformer&, const int64_t& count) {
  return {.direction = FetchDirection::Absolute, .count = count};
}

FetchTarget PEGTransformerFactory::TransformFetchRelative(
  PEGTransformer&, const int64_t& count) {
  return {.direction = FetchDirection::Relative, .count = count};
}

FetchTarget PEGTransformerFactory::TransformFetchForward(
  PEGTransformer&, const std::optional<int64_t>& amount) {
  return {.count = amount.value_or(1)};
}

FetchTarget PEGTransformerFactory::TransformFetchBackward(
  PEGTransformer&, const std::optional<int64_t>& amount) {
  return {.direction = FetchDirection::Backward, .count = amount.value_or(1)};
}

FetchTarget PEGTransformerFactory::TransformFetchRows(PEGTransformer&,
                                                      const int64_t& amount) {
  return {.count = amount};
}

int64_t PEGTransformerFactory::TransformFetchAll(PEGTransformer&) {
  return FetchTarget::kAll;
}

int64_t PEGTransformerFactory::TransformFetchCount(
  PEGTransformer&, const std::optional<std::string>& sign,
  std::unique_ptr<ParsedExpression> number) {
  const auto& literal = downCast<ConstantExpression>(*number).GetLiteral();
  if (!literal.holds_magnitude ||
      literal.magnitude > std::numeric_limits<int32_t>::max()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("syntax error at or near \"", literal.ToString(), "\""));
  }
  const auto count = static_cast<int64_t>(literal.magnitude);
  return sign == "-" ? -count : count;
}

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformCloseCursorStatement(
  PEGTransformer& transformer, const Identifier& cursor) {
  auto statement = std::make_unique<CloseCursorStatement>();
  statement->cursor = cursor;
  return statement;
}

Identifier PEGTransformerFactory::TransformCloseAll(PEGTransformer&) {
  return {};
}

}  // namespace duckdb
