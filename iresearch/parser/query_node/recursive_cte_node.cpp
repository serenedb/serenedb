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

#include "iresearch/parser/query_node/recursive_cte_node.hpp"
#include "iresearch/utils/down_cast.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::string RecursiveCTENode::ToString() const {
  return absl::StrCat(cte_map.ToString(), "(", left->ToString(), ")",
                      union_all ? " UNION ALL " : " UNION ", "(",
                      right->ToString(), ")");
}

bool RecursiveCTENode::Equals(const QueryNode* other_p) const {
  if (!QueryNode::Equals(other_p)) {
    return false;
  }
  if (this == other_p) {
    return true;
  }
  auto& other = downCast<RecursiveCTENode>(*other_p);

  if (other.union_all != union_all || other.ctename != ctename ||
      other.aliases != aliases) {
    return false;
  }

  if (!ParsedExpression::ListEquals(key_targets, other.key_targets)) {
    return false;
  }

  if (!left->Equals(other.left.get())) {
    return false;
  }
  if (!right->Equals(other.right.get())) {
    return false;
  }
  return true;
}

std::unique_ptr<QueryNode> RecursiveCTENode::Copy() const {
  auto result = std::make_unique<RecursiveCTENode>();
  result->ctename = ctename;
  result->union_all = union_all;
  result->left = left->Copy();
  result->right = right->Copy();
  result->aliases = aliases;

  for (auto& key : key_targets) {
    result->key_targets.push_back(key->Copy());
  }

  this->CopyProperties(*result);
  return std::move(result);
}

}  // namespace duckdb
