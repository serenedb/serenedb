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

#include "iresearch/common/enums/logical_operator_type.hpp"

namespace duckdb {

//! The LogicalOperatorMatcher class contains a set of matchers that can be used
//! to match LogicalOperators
class LogicalOperatorMatcher {
 public:
  virtual ~LogicalOperatorMatcher() = default;

  virtual bool Match(LogicalOperatorType type) = 0;
};

//! The SpecificLogicalTypeMatcher class matches only a single specified
//! LogicalOperatorType
class SpecificLogicalTypeMatcher : public LogicalOperatorMatcher {
 public:
  explicit SpecificLogicalTypeMatcher(LogicalOperatorType type) : type(type) {}

  bool Match(LogicalOperatorType type) override { return type == this->type; }

 private:
  LogicalOperatorType type;
};

}  // namespace duckdb
