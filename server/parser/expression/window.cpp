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

#include "server/parser/expression/window.hpp"

#include <memory>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "server/catalog/static_strings.hpp"
#include "server/parser/expression/star.hpp"

namespace duckdb {
namespace {

bool HasOffset(WindowBoundary boundary) {
  switch (boundary) {
    using enum WindowBoundary;
    case EXPR_PRECEDING_ROWS:
    case EXPR_PRECEDING_RANGE:
    case EXPR_PRECEDING_GROUPS:
    case EXPR_FOLLOWING_ROWS:
    case EXPR_FOLLOWING_RANGE:
    case EXPR_FOLLOWING_GROUPS:
      return true;
    case INVALID:
    case UNBOUNDED_PRECEDING:
    case UNBOUNDED_FOLLOWING:
    case CURRENT_ROW_RANGE:
    case CURRENT_ROW_ROWS:
    case CURRENT_ROW_GROUPS:
      return false;
  }
}

}  // namespace

WindowFrameBound FrameBoundOf(WindowBoundary boundary,
                              const BaseExpression* offset, bool is_start) {
  switch (boundary) {
    using enum WindowBoundary;
    case UNBOUNDED_PRECEDING:
      return {.words = "UNBOUNDED PRECEDING"};
    case CURRENT_ROW_ROWS:
      return {.words = "CURRENT ROW", .units = "ROWS"};
    case CURRENT_ROW_RANGE:
      return {.words = "CURRENT ROW", .units = "RANGE"};
    case CURRENT_ROW_GROUPS:
      return {.words = "CURRENT ROW", .units = "GROUPS"};
    case EXPR_PRECEDING_ROWS:
      return {offset->ToString(), " PRECEDING", "ROWS"};
    case EXPR_PRECEDING_RANGE:
      return {offset->ToString(), " PRECEDING", "RANGE"};
    case EXPR_PRECEDING_GROUPS:
      return {offset->ToString(), " PRECEDING", "GROUPS"};
    case EXPR_FOLLOWING_ROWS:
      return {offset->ToString(), " FOLLOWING", "ROWS"};
    case EXPR_FOLLOWING_RANGE:
      return {offset->ToString(), " FOLLOWING", "RANGE"};
    case EXPR_FOLLOWING_GROUPS:
      return {offset->ToString(), " FOLLOWING", "GROUPS"};
    case UNBOUNDED_FOLLOWING:
      if (!is_start) {
        return {.words = "UNBOUNDED FOLLOWING"};
      }
      [[fallthrough]];
    case INVALID:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unrecognized ", is_start ? "FROM" : "TO",
                              " in WindowExpression"));
  }
}

std::unique_ptr<WindowExpression> WindowExpression::Builtin(
  Identifier name, sdb::catalog::Kind kind) {
  auto result = std::make_unique<WindowExpression>(std::move(name));
  result->reference.builtin = kind;
  return result;
}

std::string WindowExpression::ToString() const {
  const bool in_pg_catalog =
    qualified_name.schema == irs::StaticStrings::kPgCatalogSchema;
  if ((IsBuiltin() || in_pg_catalog) && arguments.empty() &&
      (qualified_name.name == "count" || qualified_name.name == "count_star")) {
    const auto written = Copy();
    auto& window = downCast<WindowExpression>(*written);
    window.arguments.emplace_back(std::make_unique<StarExpression>());
    return ToString<WindowExpression>(
      window, IsBuiltin() ? "count" : "pg_catalog.count");
  }
  return ToString<WindowExpression>(*this, IsBuiltin()
                                             ? qualified_name.ToBuiltinString()
                                             : qualified_name.ToString());
}

void WindowExpression::VerifyOffsets(const Deserializer& deserializer) const {
  deserializer.RequirePart("start_expr", start_expr || !HasOffset(start));
  deserializer.RequirePart("end_expr", end_expr || !HasOffset(end));
}

}  // namespace duckdb
