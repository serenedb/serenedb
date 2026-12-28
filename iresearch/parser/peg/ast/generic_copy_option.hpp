////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <string>

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

struct GenericCopyOption {
  Identifier name;
  std::vector<Value> children;  // Default value
  std::unique_ptr<ParsedExpression> expression = nullptr;

  GenericCopyOption() {

  };

  GenericCopyOption(const std::string& name_p, const Value& value)
    : name(name_p) {
    children.push_back(value);
  }

  GenericCopyOption(const GenericCopyOption& other)
    : name(other.name),
      children(other.children),
      expression(other.expression ? other.expression->Copy() : nullptr) {}

  GenericCopyOption& operator=(const GenericCopyOption& other) {
    if (this == &other) {
      return *this;
    }

    name = other.name;
    children = other.children;
    expression = other.expression ? other.expression->Copy() : nullptr;

    return *this;
  }
  GenericCopyOption(GenericCopyOption&& other) noexcept = default;
  GenericCopyOption& operator=(GenericCopyOption&& other) noexcept = default;

  std::unique_ptr<ParsedExpression> GetFirstChildOrExpression() const {
    if (!children.empty()) {
      return ConstantExpression::FromValue(children[0]);
    }
    if (!expression) {
      throw InvalidInputException("No expression in GenericCopyOption");
    }
    return expression->Copy();
  }
};

}  // namespace duckdb
