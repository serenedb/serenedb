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

#include <absl/strings/str_cat.h>

#include <cstddef>
#include <deque>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/oid.hpp"
#include "server/function/graph/graph_function.hpp"
#include "server/parser/marked_name.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/tableref/graph_table_ref.hpp"

namespace duckdb {

class Binder;

template<typename... Parts>
Identifier GraphColumn(const Parts&... parts) {
  return Identifier{absl::StrCat(kHiddenColumn, "graph_", parts...)};
}

void CheckPlainExpression(Binder& binder, const ParsedExpression& expression,
                          std::string_view place);

std::string HintToCall(const GraphFunction& function);

struct GraphCall {
  const GraphFunction& Function() const noexcept {
    return *definition->function;
  }
  bool GivesTo(bool edge) const noexcept {
    return Function().kind ==
           (edge ? GraphFunctionKind::EDGE : GraphFunctionKind::VERTEX);
  }

  const sdb::catalog::GraphFunctionDefinition* definition = nullptr;
  const sdb::catalog::PropertyGraphDefinition* graph = nullptr;
  std::vector<bool> takes_part;
  std::vector<std::unique_ptr<ParsedExpression>> inputs;
  std::unique_ptr<ParsedExpression> weight;
  std::vector<std::unique_ptr<ParsedExpression>> arguments;
};

struct GraphResult {
  idx_t call = 0;
  idx_t column = 0;
};

class GraphCalls {
 public:
  GraphCalls(Binder& binder, std::string_view graph_name,
             const sdb::catalog::PropertyGraphDefinition& graph,
             const GraphTableRef& ref, bool only_names);
  GraphCalls(const GraphCalls&) = delete;

  const sdb::catalog::PropertyGraphDefinition& Graph() const noexcept {
    return *_graph;
  }
  std::vector<GraphCall>& Calls() noexcept { return _calls; }
  const GraphResult* FindResult(sdb::catalog::Oid property) const noexcept {
    const auto position = kLastResult - property;
    return position < _results.size() ? &_results[position] : nullptr;
  }
  std::vector<sdb::catalog::Oid> TakeParts() noexcept {
    return std::move(_parts);
  }

 private:
  static constexpr auto kLastResult =
    std::numeric_limits<sdb::catalog::Oid>::max();

  class Resolver;

  void Add(const FunctionExpression& written, bool returns_rows,
           bool only_names);
  void ChooseElements(GraphCall& call, const ParsedExpression* vertex_labels,
                      const ParsedExpression* edge_labels);
  std::vector<sdb::catalog::Oid> LabelsIn(const ParsedExpression& argument,
                                          std::string_view parameter,
                                          bool edge);
  std::unique_ptr<ParsedExpression> TakeInput(
    const GraphCall& call, idx_t number,
    std::unique_ptr<ParsedExpression> argument);
  void AddResults(const GraphCall& call, const ParsedExpression* names,
                  int position);

  Binder& _binder;
  std::string_view _graph_name;
  bool _is_stored;
  const sdb::catalog::PropertyGraphDefinition* _graph;
  std::deque<sdb::catalog::PropertyGraphDefinition> _graphs;
  std::vector<GraphCall> _calls;
  std::vector<GraphResult> _results;
  std::vector<sdb::catalog::Oid> _parts;
};

}  // namespace duckdb
