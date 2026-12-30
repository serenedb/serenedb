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

#include "iresearch/utils/meta/down_cast.hpp"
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

bool JoinRef::Equals(const TableRef& other_p) const {
  if (!TableRef::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<JoinRef>(other_p);
  if (using_columns.size() != other.using_columns.size()) {
    return false;
  }
  for (idx_t i = 0; i < using_columns.size(); i++) {
    if (using_columns[i] != other.using_columns[i]) {
      return false;
    }
  }
  if (nearest_count != other.nearest_count ||
      nearest_order_type != other.nearest_order_type ||
      nearest_approx != other.nearest_approx) {
    return false;
  }
  return left->Equals(*other.left) && right->Equals(*other.right) &&
         ParsedExpression::Equals(condition, other.condition) &&
         ParsedExpression::Equals(ranking_expression,
                                  other.ranking_expression) &&
         type == other.type && ref_type == other.ref_type;
}

std::unique_ptr<TableRef> JoinRef::Copy() {
  StackDepth::Check();
  auto copy = std::make_unique<JoinRef>(ref_type);
  copy->left = left->Copy();
  copy->right = right->Copy();
  if (condition) {
    copy->condition = condition->Copy();
  }
  copy->type = type;
  copy->ref_type = ref_type;
  copy->using_columns = using_columns;
  copy->is_implicit = is_implicit;
  copy->left_per_outer_row = left_per_outer_row;
  if (ranking_expression) {
    copy->ranking_expression = ranking_expression->Copy();
  }
  copy->nearest_count = nearest_count;
  copy->nearest_order_type = nearest_order_type;
  copy->nearest_approx = nearest_approx;
  CopyProperties(*copy);
  return std::move(copy);
}

}  // namespace duckdb
