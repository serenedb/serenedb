////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <string>
#include <string_view>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/query_node.hpp"

namespace duckdb {

enum class WindowBoundary : uint8_t {
  INVALID = 0,
  UNBOUNDED_PRECEDING = 1,
  UNBOUNDED_FOLLOWING = 2,
  CURRENT_ROW_RANGE = 3,
  CURRENT_ROW_ROWS = 4,
  EXPR_PRECEDING_ROWS = 5,
  EXPR_FOLLOWING_ROWS = 6,
  EXPR_PRECEDING_RANGE = 7,
  EXPR_FOLLOWING_RANGE = 8,
  CURRENT_ROW_GROUPS = 9,
  EXPR_PRECEDING_GROUPS = 10,
  EXPR_FOLLOWING_GROUPS = 11,
};

//! Represents the window exclusion mode
enum class WindowExcludeMode : uint8_t {
  NO_OTHER = 0,
  CURRENT_ROW = 1,
  GROUP = 2,
  TIES = 3,
};

const char* ToString(WindowBoundary value);

struct WindowFrameBound {
  std::string offset;
  std::string_view words;
  std::string_view units;
};

WindowFrameBound FrameBoundOf(WindowBoundary boundary,
                              const BaseExpression* offset, bool is_start);

//! The WindowExpression represents a window function in the query.
class WindowExpression : public ParsedExpression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::WINDOW;

 public:
  explicit WindowExpression(QualifiedName function_name)
    : ParsedExpression{ExpressionType::WINDOW_FUNCTION,
                       ExpressionClass::WINDOW},
      qualified_name{std::move(function_name)} {}
  static std::unique_ptr<WindowExpression> Builtin(Identifier name,
                                                   sdb::catalog::Kind kind);

  Reference reference;

 public:
  bool IsWindow() const override { return true; }

  //! Convert the Expression to a String
  std::string ToString() const override;

  bool Equals(const ParsedExpression& other) const override;
  absl::HashState HashTo(absl::HashState state) const override;

  std::unique_ptr<ParsedExpression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);

 public:
  const QualifiedName& GetQualifiedName() const { return qualified_name; }
  QualifiedName& GetQualifiedNameMutable() { return qualified_name; }
  void SetQualifiedName(QualifiedName name) {
    qualified_name = std::move(name);
  }
  const Identifier& FunctionName() const { return qualified_name.name; }
  bool IsBuiltin() const {
    return reference.builtin != sdb::catalog::Kind::None;
  }
  const std::vector<std::unique_ptr<ParsedExpression>>& Partitions() const {
    return partitions;
  }
  std::vector<std::unique_ptr<ParsedExpression>>& PartitionsMutable() {
    return partitions;
  }
  const std::vector<OrderByNode>& OrderBy() const { return orders; }
  std::vector<OrderByNode>& OrderByMutable() { return orders; }
  const std::unique_ptr<ParsedExpression>& Filter() const {
    return filter_expr;
  }
  std::unique_ptr<ParsedExpression>& FilterMutable() { return filter_expr; }
  bool HasIgnoreNulls() const { return has_ignore_nulls; }
  bool& HasIgnoreNullsMutable() { return has_ignore_nulls; }
  bool IgnoreNulls() const { return ignore_nulls; }
  bool& IgnoreNullsMutable() { return ignore_nulls; }
  bool Distinct() const { return distinct; }
  bool& DistinctMutable() { return distinct; }
  WindowBoundary WindowStart() const { return start; }
  WindowBoundary& WindowStartMutable() { return start; }
  WindowBoundary WindowEnd() const { return end; }
  WindowBoundary& WindowEndMutable() { return end; }
  WindowExcludeMode WindowExclude() const { return exclude_clause; }
  WindowExcludeMode& WindowExcludeMutable() { return exclude_clause; }
  const std::unique_ptr<ParsedExpression>& StartExpr() const {
    return start_expr;
  }
  std::unique_ptr<ParsedExpression>& StartExprMutable() { return start_expr; }
  const std::unique_ptr<ParsedExpression>& EndExpr() const { return end_expr; }
  std::unique_ptr<ParsedExpression>& EndExprMutable() { return end_expr; }
  const std::vector<OrderByNode>& ArgOrders() const { return arg_orders; }
  std::vector<OrderByNode>& ArgOrdersMutable() { return arg_orders; }

  const std::vector<FunctionArgument>& GetArguments() const {
    return arguments;
  }

  std::vector<FunctionArgument>& GetArgumentsMutable() { return arguments; }

  template<typename T>
  static std::string ToString(const T& entry, std::string_view function_name) {
    StackDepth::Check();
    const auto& arguments = [&] -> const auto& {
      if constexpr (std::is_same_v<T, WindowExpression>) {
        return entry.GetArguments();
      } else {
        return entry.GetChildren();
      }
    }();
    auto& arg_orders = entry.ArgOrders();
    auto& partitions = entry.Partitions();
    auto& orders = entry.OrderBy();

    const auto exclude_clause = entry.WindowExclude();
    // if we have an explicit EXCLUDE we always need to fill in from/to
    const bool has_frame =
      exclude_clause != WindowExcludeMode::NO_OTHER ||
      entry.WindowStart() != WindowBoundary::UNBOUNDED_PRECEDING ||
      entry.WindowEnd() != WindowBoundary::CURRENT_ROW_RANGE;
    WindowFrameBound from;
    WindowFrameBound to;
    if (has_frame) {
      from = FrameBoundOf(entry.WindowStart(), entry.StartExpr().get(), true);
      to = FrameBoundOf(entry.WindowEnd(), entry.EndExpr().get(), false);
    }
    const auto units = !to.units.empty()     ? to.units
                       : !from.units.empty() ? from.units
                                             : std::string_view{"ROWS"};

    const auto exclude_mode = [&] -> std::string_view {
      switch (exclude_clause) {
        case WindowExcludeMode::CURRENT_ROW:
          return "CURRENT ROW";
        case WindowExcludeMode::GROUP:
          return "GROUP";
        case WindowExcludeMode::TIES:
          return "TIES";
        default:
          return {};
      }
    }();

    // Only one DISTINCT is allowed (on the first argument)
    return absl::StrCat(
      function_name, "(",
      entry.Distinct() && !arguments.empty() ? "DISTINCT " : "",
      absl::StrJoin(arguments, ", ", ToStringFormatter()),
      arg_orders.empty() ? "" : " ORDER BY ",
      arg_orders.empty() ? std::string()
                         : absl::StrJoin(arg_orders, ", ", ToStringFormatter()),
      entry.IgnoreNulls() ? " IGNORE NULLS" : "",
      entry.Filter() ? ") FILTER (WHERE " : "",
      entry.Filter() ? entry.Filter()->ToString() : std::string(), ") OVER (",
      partitions.empty() ? "" : "PARTITION BY ",
      partitions.empty() ? std::string()
                         : absl::StrJoin(partitions, ", ", ToStringFormatter()),
      orders.empty()       ? ""
      : partitions.empty() ? "ORDER BY "
                           : " ORDER BY ",
      orders.empty() ? std::string()
                     : absl::StrJoin(orders, ", ", ToStringFormatter()),
      has_frame && (!partitions.empty() || !orders.empty()) ? " " : "",
      has_frame ? units : "", has_frame ? " BETWEEN " : "", from.offset,
      from.words, has_frame ? " AND " : "", to.offset, to.words,
      exclude_clause != WindowExcludeMode::NO_OTHER ? " EXCLUDE " : "",
      exclude_mode, ")");
  }

 private:
  QualifiedName qualified_name;
  //! The child expression of the main window function
  std::vector<FunctionArgument> arguments;
  //! The set of expressions to partition by
  std::vector<std::unique_ptr<ParsedExpression>> partitions;
  //! The set of ordering clauses
  std::vector<OrderByNode> orders;
  //! Expression representing a filter, only used for aggregates
  std::unique_ptr<ParsedExpression> filter_expr;
  //! True if we parsed IGNORE/RESPECT NULLS
  bool has_ignore_nulls = false;
  //! True to ignore NULL values
  bool ignore_nulls = false;
  //! Whether or not the aggregate function is distinct, only used for
  //! aggregates
  bool distinct = false;
  //! The window boundaries
  WindowBoundary start = WindowBoundary::INVALID;
  WindowBoundary end = WindowBoundary::INVALID;
  //! The EXCLUDE clause
  WindowExcludeMode exclude_clause = WindowExcludeMode::NO_OTHER;

  std::unique_ptr<ParsedExpression> start_expr;
  std::unique_ptr<ParsedExpression> end_expr;

  //! The set of argument ordering clauses
  //! These are distinct from the frame ordering clauses e.g., the "x" in
  //! FIRST_VALUE(a ORDER BY x) OVER (PARTITION BY p ORDER BY s)
  std::vector<OrderByNode> arg_orders;

 private:
  WindowExpression()
    : ParsedExpression{ExpressionType::WINDOW_FUNCTION,
                       ExpressionClass::WINDOW} {}

  void VerifyOffsets(const Deserializer& deserializer) const;
};

}  // namespace duckdb
