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

#include <cstddef>
#include <type_traits>

#include "iresearch/types/hugeint_t.hpp"

namespace duckdb {

struct NumericValueUnion {
  alignas(hugeint_t) std::byte bytes[sizeof(hugeint_t)];

  template<typename T, typename Self>
  auto& GetReferenceUnsafe(this Self& self) {
    static_assert(sizeof(T) <= sizeof(bytes));
    return reinterpret_cast<
      std::conditional_t<std::is_const_v<Self>, const T, T>&>(self.bytes);
  }
};

}  // namespace duckdb
