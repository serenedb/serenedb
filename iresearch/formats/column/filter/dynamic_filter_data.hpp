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

#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/sync/published.hpp"

namespace duckdb {

struct DynamicFilterData {
 public:
  DynamicFilterData(ExpressionType comparison_type_p, LogicalType type_p)
    : comparison_type(comparison_type_p), type(std::move(type_p)) {}

  const ExpressionType comparison_type;
  const LogicalType type;
  bool returns_least_keys = false;

  const irs::Published<Value>& Constant() const { return constant; }
  void SetValue(Value val);
  void Reset() { constant.Reset(); }

 private:
  irs::Published<Value> constant;
};

}  // namespace duckdb
