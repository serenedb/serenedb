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

#include "server/planner/operator/join_type.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

bool IsLeftOuterJoin(JoinType type) {
  return type == JoinType::LEFT || type == JoinType::OUTER;
}

bool IsRightOuterJoin(JoinType type) {
  return type == JoinType::OUTER || type == JoinType::RIGHT;
}

bool PropagatesBuildSide(JoinType type) {
  return type == JoinType::OUTER || type == JoinType::RIGHT ||
         type == JoinType::RIGHT_ANTI || type == JoinType::RIGHT_SEMI;
}

bool HasInverseJoinType(JoinType type) {
  return type != JoinType::SINGLE && type != JoinType::MARK;
}

JoinType InverseJoinType(JoinType type) {
  D_ASSERT(HasInverseJoinType(type));
  switch (type) {
    case JoinType::LEFT:
      return JoinType::RIGHT;
    case JoinType::RIGHT:
      return JoinType::LEFT;
    case JoinType::INNER:
      return JoinType::INNER;
    case JoinType::OUTER:
      return JoinType::OUTER;
    case JoinType::SEMI:
      return JoinType::RIGHT_SEMI;
    case JoinType::ANTI:
      return JoinType::RIGHT_ANTI;
    case JoinType::RIGHT_SEMI:
      return JoinType::SEMI;
    case JoinType::RIGHT_ANTI:
      return JoinType::ANTI;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("InverseJoinType for JoinType::", magic_enum::enum_name(type)));
  }
}

}  // namespace duckdb
