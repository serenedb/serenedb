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

#include "iresearch/parser/peg/matcher/operator_matcher.hpp"

namespace duckdb {

bool OperatorMatcher::HasSpecialPrecedence(std::string_view operator_name) {
  switch (operator_name.size()) {
    case 1:
      switch (operator_name[0]) {
        case '=':
        case '<':
        case '>':
        case '~':
          return true;
        default:
          return false;
      }
    case 2:
      return operator_name == "<=" || operator_name == ">=" ||
             operator_name == "!=" || operator_name == "==" ||
             operator_name == "<>" || operator_name == "~~" ||
             operator_name == "~*" || operator_name == "!~";
    case 3:
      return operator_name == "~~*" || operator_name == "~~~" ||
             operator_name == "!~~" || operator_name == "!~*";
    case 4:
      return operator_name == "!~~*";
    default:
      return false;
  }
}

}  // namespace duckdb
