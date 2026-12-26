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

#include <absl/algorithm/container.h>

#include <vector>

#include "iresearch/common/common.hpp"
#include "iresearch/common/enums/expression_type.hpp"

namespace duckdb {

//! The ExpressionTypeMatcher class contains a set of matchers that can be used
//! to pattern match ExpressionTypes
class ExpressionTypeMatcher {
 public:
  virtual ~ExpressionTypeMatcher() = default;

  virtual bool Match(ExpressionType type) const = 0;
};

//! The SpecificExpressionTypeMatcher class matches a single specified
//! Expression type
class SpecificExpressionTypeMatcher : public ExpressionTypeMatcher {
 public:
  explicit SpecificExpressionTypeMatcher(ExpressionType type) : type(type) {}

  bool Match(ExpressionType type) const override { return type == this->type; }

 private:
  ExpressionType type;
};

//! The ManyExpressionTypeMatcher class matches a set of ExpressionTypes
class ManyExpressionTypeMatcher : public ExpressionTypeMatcher {
 public:
  explicit ManyExpressionTypeMatcher(std::vector<ExpressionType> types)
    : types(std::move(types)) {}

  bool Match(ExpressionType type) const override {
    return absl::c_linear_search(types, type);
  }

 private:
  std::vector<ExpressionType> types;
};

//! The ComparisonExpressionTypeMatcher class matches a comparison expression
class ComparisonExpressionTypeMatcher : public ExpressionTypeMatcher {
 public:
  bool Match(ExpressionType type) const override {
    return type == ExpressionType::COMPARE_EQUAL ||
           type == ExpressionType::COMPARE_GREATERTHANOREQUALTO ||
           type == ExpressionType::COMPARE_LESSTHANOREQUALTO ||
           type == ExpressionType::COMPARE_LESSTHAN ||
           type == ExpressionType::COMPARE_GREATERTHAN ||
           type == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
  }
};

}  // namespace duckdb
