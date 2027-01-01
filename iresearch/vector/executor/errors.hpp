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

#include <stdint.h>

#include <type_traits>

namespace duckdb {

//! Whether or not a function can throw an error or not
enum class FunctionErrors : uint8_t {
  CANNOT_ERROR = 0,
  CAN_THROW_RUNTIME_ERROR = 1,
  HIDES_ARGUMENT_ERRORS = 2,
};

//! A function given by its name would be called through a pointer for every row
template<typename FUNC>
consteval void RequireInlineCall() {
  static_assert(!std::is_pointer_v<std::remove_cvref_t<FUNC>>,
                "pass a lambda that calls the function");
}

}  // namespace duckdb
