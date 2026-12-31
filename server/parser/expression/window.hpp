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

  static std::string_view ToUnits(const WindowBoundary boundary,
                                  const WindowBoundary rows,
                                  const WindowBoundary range,
                                  const WindowBoundary groups) {
    if (boundary == rows) {
      return "ROWS";
    } else if (boundary == range) {
      return "RANGE";
    } else {
      return "GROUPS";
    }
  }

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

    // Rows/Range
    std::string_view units = "ROWS";
    std::string from;
    auto window_start = entry.WindowStart();
    auto window_end = entry.WindowEnd();
    auto& start_expr = entry.StartExpr();
    auto& end_expr = entry.EndExpr();
    switch (window_start) {
      case WindowBoundary::CURRENT_ROW_RANGE:
      case WindowBoundary::CURRENT_ROW_ROWS:
      case WindowBoundary::CURRENT_ROW_GROUPS:
        from = "CURRENT ROW";
        units = ToUnits(window_start, WindowBoundary::CURRENT_ROW_ROWS,
                        WindowBoundary::CURRENT_ROW_RANGE,
                        WindowBoundary::CURRENT_ROW_GROUPS);
        break;
      case WindowBoundary::UNBOUNDED_PRECEDING:
        if (window_end != WindowBoundary::CURRENT_ROW_RANGE) {
          from = "UNBOUNDED PRECEDING";
        }
        break;
      case WindowBoundary::EXPR_PRECEDING_ROWS:
      case WindowBoundary::EXPR_PRECEDING_RANGE:
      case WindowBoundary::EXPR_PRECEDING_GROUPS:
        from = absl::StrCat(start_expr->ToString(), " PRECEDING");
        units = ToUnits(window_start, WindowBoundary::EXPR_PRECEDING_ROWS,
                        WindowBoundary::EXPR_PRECEDING_RANGE,
                        WindowBoundary::EXPR_PRECEDING_GROUPS);
        break;
      case WindowBoundary::EXPR_FOLLOWING_ROWS:
      case WindowBoundary::EXPR_FOLLOWING_RANGE:
      case WindowBoundary::EXPR_FOLLOWING_GROUPS:
        from = absl::StrCat(start_expr->ToString(), " FOLLOWING");
        units = ToUnits(window_start, WindowBoundary::EXPR_FOLLOWING_ROWS,
                        WindowBoundary::EXPR_FOLLOWING_RANGE,
                        WindowBoundary::EXPR_FOLLOWING_GROUPS);
        break;
      case WindowBoundary::UNBOUNDED_FOLLOWING:
      case WindowBoundary::INVALID:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Unrecognized FROM in WindowExpression"));
    }

    std::string to;
    switch (window_end) {
      case WindowBoundary::CURRENT_ROW_RANGE:
        if (window_start != WindowBoundary::UNBOUNDED_PRECEDING) {
          to = "CURRENT ROW";
          units = "RANGE";
        }
        break;
      case WindowBoundary::CURRENT_ROW_ROWS:
      case WindowBoundary::CURRENT_ROW_GROUPS:
        to = "CURRENT ROW";
        units = ToUnits(window_end, WindowBoundary::CURRENT_ROW_ROWS,
                        WindowBoundary::CURRENT_ROW_RANGE,
                        WindowBoundary::CURRENT_ROW_GROUPS);
        break;
      case WindowBoundary::UNBOUNDED_PRECEDING:
        to = "UNBOUNDED PRECEDING";
        break;
      case WindowBoundary::UNBOUNDED_FOLLOWING:
        to = "UNBOUNDED FOLLOWING";
        break;
      case WindowBoundary::EXPR_PRECEDING_ROWS:
      case WindowBoundary::EXPR_PRECEDING_RANGE:
      case WindowBoundary::EXPR_PRECEDING_GROUPS:
        to = absl::StrCat(end_expr->ToString(), " PRECEDING");
        units = ToUnits(window_end, WindowBoundary::EXPR_PRECEDING_ROWS,
                        WindowBoundary::EXPR_PRECEDING_RANGE,
                        WindowBoundary::EXPR_PRECEDING_GROUPS);
        break;
      case WindowBoundary::EXPR_FOLLOWING_ROWS:
      case WindowBoundary::EXPR_FOLLOWING_RANGE:
      case WindowBoundary::EXPR_FOLLOWING_GROUPS:
        to = absl::StrCat(end_expr->ToString(), " FOLLOWING");
        units = ToUnits(window_end, WindowBoundary::EXPR_FOLLOWING_ROWS,
                        WindowBoundary::EXPR_FOLLOWING_RANGE,
                        WindowBoundary::EXPR_FOLLOWING_GROUPS);
        break;
      case WindowBoundary::INVALID:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Unrecognized TO in WindowExpression"));
    }
    auto exclude_clause = entry.WindowExclude();
    if (exclude_clause != WindowExcludeMode::NO_OTHER) {
      // if we have an explicit EXCLUDE we always need to fill in from/to
      if (from.empty()) {
        from = "UNBOUNDED PRECEDING";
      }
      if (to.empty()) {
        to = "CURRENT ROW";
        units = "RANGE";
      }
    }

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

    const bool has_frame = !from.empty() || !to.empty();
    const bool has_range = !from.empty() && !to.empty();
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
      has_frame ? units : "",
      has_range   ? " BETWEEN "
      : has_frame ? " "
                  : "",
      from, has_range ? " AND " : "", to,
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
