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
#include <vector>

#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/utils/containers/string_map_set.hpp"

namespace duckdb {

struct PEGExpression {
  enum class Type : uint8_t {
    LITERAL,          // keyword/string literal
    REFERENCE,        // reference to a parameter or another rule
    FUNCTION_CALL,    // function-call marker wrapping a child
    SEQUENCE,         // ordered "AND" of children
    CHOICE,           // "OR" between children ('/')
    OPTIONAL,         // child?
    REPEAT,           // child+  (one or more)
    OPTIONAL_REPEAT,  // child*  (zero or more)
    REGEX,            // regex
  };

 public:
  explicit PEGExpression(Type type_p) : type(type_p), text(string_t("")) {}
  PEGExpression(Type type_p, string_t text_p) : type(type_p), text(text_p) {}

 public:
  Type type;
  //! literal text / reference name / function name
  string_t text;
  //! used by SEQUENCE, CHOICE, OPTIONAL, REPEAT*, FUNCTION_CALL
  std::vector<PEGExpression> children;
};

struct PEGRule {
 public:
  PEGRule(string_map_t<idx_t>&& parameters, PEGExpression&& expression)
    : parameters(std::move(parameters)), expression(std::move(expression)) {}

 public:
  string_map_t<idx_t> parameters;
  PEGExpression expression;
};

struct PEGParser {
 public:
  void ParseRules(const char* grammar);

  std::vector<std::pair<string_t, PEGRule>> rules;
};

inline bool IsPEGOperator(char c) {
  switch (c) {
    case '/':
    case '?':
    case '(':
    case ')':
    case '*':
    case '+':
    case '!':
      return true;
    default:
      return false;
  }
}

}  // namespace duckdb
