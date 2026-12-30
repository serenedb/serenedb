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

#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "server/parser/expression_map.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/planner/expression/columnref.hpp"

namespace duckdb {

class Binder;
class Expression;
class SelectNode;
struct SelectBindState;

//! The ORDER binder is responsible for binding an expression within the ORDER
//! BY clause of a SQL statement
class OrderBinder {
 public:
  static constexpr std::string_view kPosition = "position";
  static constexpr std::string_view kItem = "item";

  OrderBinder(std::vector<std::reference_wrapper<Binder>> binders,
              SelectBindState& bind_state)
    : binders(std::move(binders)),
      extra_list(nullptr),
      bind_state(bind_state) {}
  OrderBinder(std::vector<std::reference_wrapper<Binder>> binders,
              SelectNode& node, SelectBindState& bind_state);

 public:
  std::unique_ptr<Expression> Bind(std::unique_ptr<ParsedExpression> expr);

  bool HasExtraList() const { return extra_list; }
  const std::vector<std::reference_wrapper<Binder>>& GetBinders() const {
    return binders;
  }

  std::unique_ptr<Expression> CreateExtraReference(
    std::unique_ptr<ParsedExpression> expr);

  //! Sets the query component, for error messages
  void SetQueryComponent(std::string component = std::string());

 private:
  std::unique_ptr<Expression> CreateProjectionReference(ParsedExpression& expr,
                                                        const idx_t index);
  std::unique_ptr<Expression> CreateTarget(ParsedExpression& expr,
                                           std::string_view collation) const;
  optional_idx TryGetProjectionReference(ParsedExpression& expr) const;

 private:
  std::vector<std::reference_wrapper<Binder>> binders;
  optional_ptr<std::vector<std::unique_ptr<ParsedExpression>>> extra_list;
  SelectBindState& bind_state;
  std::string query_component = "ORDER BY";
};

}  // namespace duckdb
