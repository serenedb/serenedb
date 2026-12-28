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

#include <memory>
#include <string>
#include <vector>

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/parser/query_node.hpp"

namespace duckdb {

struct CopyInfo {
  std::unique_ptr<CopyInfo> Copy() const;
  bool Equals(const CopyInfo& other) const;
  std::string ToString() const;
  std::string OptionsToString() const;
  std::string TableToString() const;
  std::unique_ptr<QueryNode> TakeSource();

  QualifiedName table;
  std::vector<Identifier> select_list;
  std::string format;
  std::unique_ptr<ParsedExpression> file_path_expression;
  std::string file_path;
  identifier_map_t<std::unique_ptr<ParsedExpression>> parsed_options;
  identifier_map_t<std::vector<Value>> options;
  std::unique_ptr<QueryNode> select_statement;
  std::unique_ptr<ParsedExpression> where_clause;
  bool is_from = false;
  bool is_format_auto_detected = true;
};

}  // namespace duckdb
