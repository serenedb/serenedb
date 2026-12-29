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

#include "server/parser/query_node/set_operation.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/system/stack_depth.hpp"

namespace duckdb {

SetOperationNode::SetOperationNode()
  : QueryNode(QueryNodeType::SET_OPERATION_NODE) {}

SetOperationNode::SetOperationNode(
  SetOperationType setop_type, std::vector<std::unique_ptr<QueryNode>> children,
  bool setop_all)
  : QueryNode(QueryNodeType::SET_OPERATION_NODE),
    setop_type(setop_type),
    setop_all(setop_all),
    children(std::move(children)) {}

std::string SetOperationNode::ToString() const {
  const auto keyword = [&]() -> std::string_view {
    switch (setop_type) {
      case SetOperationType::UNION:
        return setop_all ? "UNION ALL" : "UNION";
      case SetOperationType::UNION_BY_NAME:
        return setop_all ? "UNION ALL BY NAME" : "UNION BY NAME";
      case SetOperationType::EXCEPT:
        return setop_all ? "EXCEPT ALL" : "EXCEPT";
      case SetOperationType::INTERSECT:
        return setop_all ? "INTERSECT ALL" : "INTERSECT";
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Unsupported set operation type"));
    }
  };
  const auto rest = absl::StrJoin(
    children.begin() + 1, children.end(), "",
    [&](std::string* out, const std::unique_ptr<QueryNode>& child) {
      absl::StrAppend(out, keyword(), " (", child->ToString(), ")");
    });
  return WithResultModifiers(
    absl::StrCat(cte_map.ToString(), "(", children[0]->ToString(), ") ", rest));
}

bool SetOperationNode::Equals(const QueryNode* other_p) const {
  if (!QueryNode::Equals(other_p)) {
    return false;
  }
  if (this == other_p) {
    return true;
  }
  auto& other = downCast<SetOperationNode>(*other_p);
  if (setop_type != other.setop_type) {
    return false;
  }
  if (setop_all != other.setop_all) {
    return false;
  }
  if (children.size() != other.children.size()) {
    return false;
  }
  for (idx_t i = 0; i < children.size(); i++) {
    if (!children[i]->Equals(other.children[i].get())) {
      return false;
    }
  }
  return true;
}

std::unique_ptr<QueryNode> SetOperationNode::Copy() const {
  StackDepth::Check();
  auto result = std::make_unique<SetOperationNode>();
  result->setop_type = setop_type;
  result->setop_all = setop_all;
  for (auto& child : children) {
    result->children.push_back(child->Copy());
  }
  this->CopyProperties(*result);
  return std::move(result);
}

void SetOperationNode::VerifyChildren(const Deserializer& deserializer) const {
  if (children.size() < 2) {
    deserializer.ThrowInvalid(
      "SetOperationNode must have at least two children");
  }
  if (children.size() > 2 && setop_type != SetOperationType::UNION &&
      setop_type != SetOperationType::UNION_BY_NAME) {
    deserializer.ThrowInvalid("Only a UNION can have more than two children");
  }
  if (absl::c_linear_search(children, nullptr)) {
    deserializer.ThrowInvalid("SetOperationNode children cannot be NULL");
  }
}

}  // namespace duckdb
