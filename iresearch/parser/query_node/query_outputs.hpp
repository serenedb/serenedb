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

#pragma once

#include "iresearch/parser/query_node.hpp"
#include "iresearch/parser/query_node/delete_query_node.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/query_node/merge_query_node.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/query_node/update_query_node.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

template<typename Node>
auto OutputsOf(Node& node)
  -> decltype(&downCast<SelectNode>(node).select_list) {
  switch (node.type) {
    using enum QueryNodeType;
    case SELECT_NODE:
      return &downCast<SelectNode>(node).select_list;
    case INSERT_QUERY_NODE:
      return &downCast<InsertQueryNode>(node).returning_list;
    case UPDATE_QUERY_NODE:
      return &downCast<UpdateQueryNode>(node).returning_list;
    case DELETE_QUERY_NODE:
      return &downCast<DeleteQueryNode>(node).returning_list;
    case MERGE_QUERY_NODE:
      return &downCast<MergeQueryNode>(node).returning_list;
    default:
      return nullptr;
  }
}

}  // namespace duckdb
