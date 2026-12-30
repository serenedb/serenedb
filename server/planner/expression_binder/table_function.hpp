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

#include "server/planner/expression_binder.hpp"

namespace duckdb {

//! The table function binder can bind standard table function parameters (i.e.,
//! non-table-in-out functions)
class TableFunctionBinder : public ExpressionBinder {
 public:
  TableFunctionBinder(Binder& binder, ClientContext& context,
                      std::string table_function_name_p = std::string(),
                      std::string clause_p = "Table function",
                      bool identifiers_are_strings_p = false)
    : ExpressionBinder(binder, context),
      identifiers_are_strings(identifiers_are_strings_p),
      names_are_values(identifiers_are_strings_p),
      table_function_name(std::move(table_function_name_p)),
      clause(std::move(clause_p)) {}

 public:
  void DisableSQLValueFunctions() { accept_sql_value_functions = false; }
  void EnableSQLValueFunctions() { accept_sql_value_functions = true; }

 protected:
  BindResult BindLambdaReference(LambdaRefExpression& expr, idx_t depth);
  BindResult BindColumnReference(std::unique_ptr<ParsedExpression>& expr,
                                 idx_t depth, bool root_expression);
  BindResult BindExpression(std::unique_ptr<ParsedExpression>& expr,
                            idx_t depth, bool root_expression = false) override;

  std::string UnsupportedAggregateMessage() override {
    return absl::StrCat(clause, " cannot contain aggregates!");
  }

 private:
  //! Whether sql_value_functions (GetSQLValueFunctionName) are considered when
  //! binding column refs
  bool accept_sql_value_functions = true;
  bool identifiers_are_strings = false;
  bool names_are_values = false;
  std::string table_function_name;
  std::string clause;
};

}  // namespace duckdb
