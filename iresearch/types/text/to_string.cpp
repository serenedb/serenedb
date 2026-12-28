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

#include "iresearch/types/text/to_string.hpp"

#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/uhugeint.hpp"

namespace duckdb {

template<>
std::string NumericHelper::ToString(hugeint_t value) {
  return Hugeint::ToString(value);
}

template<>
std::string NumericHelper::ToString(uhugeint_t value) {
  return Uhugeint::ToString(value);
}

}  // namespace duckdb
