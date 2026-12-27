////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/parser/query_node/copy_query_node.hpp"

#include <absl/strings/strip.h>

#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

std::string CopyQueryNode::ToString() const {
  return std::string{absl::StripSuffix(info->ToString(), ";")};
}

bool CopyQueryNode::Equals(const QueryNode* other) const {
  return this == other || (QueryNode::Equals(other) &&
                           info->Equals(*downCast<CopyQueryNode>(*other).info));
}

std::unique_ptr<QueryNode> CopyQueryNode::Copy() const {
  auto result = std::make_unique<CopyQueryNode>(info->Copy());
  CopyProperties(*result);
  return result;
}

void CopyQueryNode::Serialize(Serializer& serializer) const {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("COPY is not allowed in a stored definition"));
}

}  // namespace duckdb
