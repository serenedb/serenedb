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

#include <string>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/formats/values/postgres_bool.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/parsed_expression.hpp"

namespace duckdb {

struct GenericCopyOption {
  Identifier name;
  std::vector<Value> children;  // Default value
  std::unique_ptr<ParsedExpression> expression = nullptr;

  GenericCopyOption() {}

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

  bool IsOn() const {
    const auto& option = name.GetIdentifierName();
    if (expression) {
      const Value value{expression->ToString()};
      return ParsePostgresBoolOption({&value, 1}, option);
    }
    return ParsePostgresBoolOption(children, option);
  }

  std::unique_ptr<ParsedExpression> GetFirstChildOrExpression() const {
    if (!children.empty()) {
      return ConstantExpression::FromValue(children[0]);
    }
    if (!expression) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("No expression in GenericCopyOption"));
    }
    return expression->Copy();
  }
};

}  // namespace duckdb
