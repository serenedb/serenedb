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

#include "iresearch/common/types.hpp"
#include "iresearch/optimizer/matcher/type_matcher.hpp"

namespace duckdb {

//! The TypeMatcherId class contains a set of matchers that can be used to
//! pattern match TypeIds for Rules
class TypeMatcherId : public TypeMatcher {
 public:
  explicit TypeMatcherId(LogicalTypeId type_id_p) : type_id(type_id_p) {}

  bool Match(const LogicalType& type) const override {
    return type.id() == this->type_id;
  }

 private:
  LogicalTypeId type_id;
};

}  // namespace duckdb
