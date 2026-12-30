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

#include "iresearch/utils/constants.hpp"

namespace duckdb {

enum class ConstraintCheckMode : uint8_t {
  DEFAULT,
  IMMEDIATE,
  DEFERRED,
  DEFERRABLE,
};

constexpr bool IsDeferrable(ConstraintCheckMode mode) noexcept {
  return mode == ConstraintCheckMode::DEFERRED ||
         mode == ConstraintCheckMode::DEFERRABLE;
}

constexpr std::string_view AttributesOf(ConstraintCheckMode mode) noexcept {
  switch (mode) {
    case ConstraintCheckMode::DEFAULT:
    case ConstraintCheckMode::IMMEDIATE:
      return "";
    case ConstraintCheckMode::DEFERRED:
      return " DEFERRABLE INITIALLY DEFERRED";
    case ConstraintCheckMode::DEFERRABLE:
      return " DEFERRABLE";
  }
}

}  // namespace duckdb
