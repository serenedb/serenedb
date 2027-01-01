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

#include "server/parser/tableref/join.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <array>

#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/parser/keyword_helper.hpp"

namespace duckdb {

//! True if the join type is expressible with standard SQL JOIN syntax (e.g.
//! INNER JOIN, LEFT JOIN). Internal join types (MARK, SINGLE, ...) instead use
//! the JOIN BY (TYPE <type>) form.
static bool JoinTypeUsesStandardSyntax(JoinType type) {
  switch (type) {
    case JoinType::INNER:
    case JoinType::LEFT:
    case JoinType::RIGHT:
    case JoinType::OUTER:
    case JoinType::SEMI:
    case JoinType::ANTI:
      return true;
    default:
      return false;
  }
}

void JoinRef::VerifyKind(const Deserializer& deserializer) const {
  deserializer.RequirePart(
    "ranking_expression",
    ref_type != JoinRefType::NEAREST || ranking_expression);
  if (ref_type != JoinRefType::REGULAR && !JoinTypeUsesStandardSyntax(type)) {
    deserializer.ThrowInvalid(
      absl::StrCat("A join can't be both ", magic_enum::enum_name(ref_type),
                   " and ", magic_enum::enum_name(type)));
  }
}

std::string JoinRef::ToString() const {
  StackDepth::Check();
  const auto type_name = magic_enum::enum_name(type);
  const auto [join_prefix, join_type,
              join_suffix] = [&] -> std::array<std::string_view, 3> {
    switch (ref_type) {
      case JoinRefType::REGULAR:
        if (JoinTypeUsesStandardSyntax(type)) {
          return {"", type_name, " JOIN "};
        }
        return {"JOIN BY (TYPE ", type_name, ") "};
      case JoinRefType::NATURAL:
        return {"NATURAL ", type_name, " JOIN "};
      case JoinRefType::ASOF:
        return {"ASOF ", type_name, " JOIN "};
      case JoinRefType::CROSS:
        return {"", "", is_implicit ? ", " : "CROSS JOIN "};
      case JoinRefType::POSITIONAL:
        return {"", "", "POSITIONAL JOIN "};
      case JoinRefType::DEPENDENT:
        return {"", "", "DEPENDENT JOIN "};
      case JoinRefType::NEAREST:
        return {"", type_name, " JOIN "};
    }
    return {};
  }();
  if (ref_type == JoinRefType::NEAREST) {
    return absl::StrCat(
      is_implicit ? "" : "(", left->ToString(), " ", join_prefix, join_type,
      join_suffix, right->ToString(), nearest_approx ? " APPROX" : " EXACT",
      " NEAREST ", nearest_count,
      nearest_order_type == OrderType::DESCENDING ? " BY SIMILARITY "
                                                  : " BY DISTANCE ",
      ranking_expression->ToString(), is_implicit ? "" : ")");
  }
  D_ASSERT(!condition || using_columns.empty());
  const bool has_using = !condition && !using_columns.empty();
  return absl::StrCat(
    is_implicit ? "" : "(", left->ToString(), " ", join_prefix, join_type,
    join_suffix, right->ToString(),
    condition   ? " ON ("
    : has_using ? " USING ("
                : "",
    condition ? condition->ToString() : std::string(),
    has_using ? absl::StrJoin(using_columns, ", ", SQLIdentifierFormatter())
              : std::string(),
    condition || has_using ? ")" : "", is_implicit ? "" : ")");
}

}  // namespace duckdb
