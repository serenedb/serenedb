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

#include <magic_enum/magic_enum.hpp>

#include "iresearch/utils/constants.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Join Types
//===--------------------------------------------------------------------===//
enum class JoinType : uint8_t {
  INVALID = 0,  // invalid join type
  LEFT = 1,     // left
  RIGHT = 2,    // right
  INNER = 3,    // inner
  OUTER = 4,    // outer
  SEMI = 5,     // LEFT SEMI join returns left side row ONLY if it has a join
                // partner, no duplicates.
  ANTI = 6,     // LEFT ANTI join returns left side row ONLY if it has NO join
                // partner, no duplicates
  MARK = 7,     // MARK join returns marker indicating whether or not there is a
                // join partner (true), there is no join partner (false)
  SINGLE =
    8,  // SINGLE join is like LEFT OUTER JOIN, BUT returns at most one join
        // partner per entry on the LEFT side (and NULL if no partner is found)
  RIGHT_SEMI = 9,   // RIGHT SEMI join is created by the optimizer when the
                    // children of a semi join need to be switched so that the
                    // build side can be the smaller table
  RIGHT_ANTI = 10,  // RIGHT ANTI join is created by the optimizer when the
                    // children of an anti join need to be switched so that the
                    // build side can be the smaller table
};

//! True if join is left or full outer join
constexpr bool IsLeftOuterJoin(JoinType type) {
  return type == JoinType::LEFT || type == JoinType::OUTER;
}

//! True if join is rght or full outer join
constexpr bool IsRightOuterJoin(JoinType type) {
  return type == JoinType::OUTER || type == JoinType::RIGHT;
}

//! Whether the build side is propagated out of the join
constexpr bool PropagatesBuildSide(JoinType type) {
  return IsRightOuterJoin(type) || type == JoinType::RIGHT_ANTI ||
         type == JoinType::RIGHT_SEMI;
}

//! Whether the columns of a side are in the output of the join, which for a
//! MARK join are the marker and those of the left side
constexpr bool OutputsSide(JoinType type, idx_t side) {
  using enum JoinType;
  return side == 0 ? type != RIGHT_SEMI && type != RIGHT_ANTI
                   : type != SEMI && type != ANTI && type != MARK;
}

//! Whether the columns of a side are NULL for a row of the other side that has
//! no match
constexpr bool PadsSide(JoinType type, idx_t side) {
  return side == 0 ? IsRightOuterJoin(type)
                   : IsLeftOuterJoin(type) || type == JoinType::SINGLE;
}

//! Whether the columns of a side come out of the join as they went in
constexpr bool KeepsSide(JoinType type, idx_t side) {
  return OutputsSide(type, side) && !PadsSide(type, side);
}

//! Whether the join leaves out a row of this side that has no match
constexpr bool DropsUnmatched(JoinType type, idx_t side) {
  switch (type) {
    case JoinType::INNER:
    case JoinType::SEMI:
    case JoinType::RIGHT_SEMI:
      return true;
    case JoinType::MARK:
    case JoinType::ANTI:
    case JoinType::LEFT:
    case JoinType::SINGLE:
      return side == 1;
    case JoinType::RIGHT_ANTI:
    case JoinType::RIGHT:
      return side == 0;
    default:
      return false;
  }
}

//! Whether the JoinType has an inverse
bool HasInverseJoinType(JoinType type);

//! Gets the inverse JoinType, e.g., LEFT -> RIGHT
JoinType InverseJoinType(JoinType type);

}  // namespace duckdb
namespace magic_enum {

template<>
constexpr customize::customize_t customize::enum_name<duckdb::JoinType>(
  duckdb::JoinType value) noexcept {
  if (value == duckdb::JoinType::OUTER) {
    return "FULL";
  }
  return default_tag;
}

}  // namespace magic_enum
