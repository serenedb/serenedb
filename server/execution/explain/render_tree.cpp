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

#include "server/execution/explain/render_tree.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>

#include <span>
#include <utility>

#include "server/execution/aggregate/hash_aggregate.hpp"
#include "server/execution/scan/positional_scan.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/session/profiler/profiling_node.hpp"

namespace duckdb {

struct PipelineRenderNode {
  explicit PipelineRenderNode(const PhysicalOperator& op) : op(op) {}

  const PhysicalOperator& op;
  std::unique_ptr<PipelineRenderNode> child;
};

}  // namespace duckdb
namespace {

using duckdb::LogicalOperator;
using duckdb::LogicalOperatorType;
using duckdb::PhysicalOperator;
using duckdb::PhysicalOperatorType;
using duckdb::PhysicalPositionalScan;
using duckdb::PipelineRenderNode;
using duckdb::RenderTreeNode;

//! Secure views must not expose anything about their contents - the operators
//! inside the view are never rendered, regardless of the output format. For the
//! profiling tree the subtree has already been folded into the boundary node by
//! the query profiler, so there is nothing left to hide there.
template<typename T>
static bool HidesChildren(const T& op) {
  return false;
}

template<>
bool HidesChildren(const LogicalOperator& op) {
  return op.type == LogicalOperatorType::LOGICAL_SECURE_VIEW;
}

template<>
bool HidesChildren(const PhysicalOperator& op) {
  return op.type == PhysicalOperatorType::SECURE_VIEW;
}

template<>
bool HidesChildren(const PipelineRenderNode& op) {
  return HidesChildren(op.op);
}

class TreeChildrenIterator {
 public:
  template<typename T>
  static bool HasChildren(const T& op) {
    return !HidesChildren(op) && !op.children.empty();
  }
  template<typename T>
  static void Iterate(const T& op,
                      const std::function<void(const T& child)>& callback) {
    if (HidesChildren(op)) {
      return;
    }
    for (auto& child : op.children) {
      callback(*child);
    }
  }
};

template<>
bool TreeChildrenIterator::HasChildren(const PhysicalOperator& op) {
  return !HidesChildren(op) && !op.GetChildren().empty();
}
template<>
void TreeChildrenIterator::Iterate(
  const PhysicalOperator& op,
  const std::function<void(const PhysicalOperator& child)>& callback) {
  if (HidesChildren(op)) {
    return;
  }
  for (auto& child : op.GetChildren()) {
    callback(child);
  }
}

template<>
bool TreeChildrenIterator::HasChildren(const PipelineRenderNode& op) {
  return !HidesChildren(op) && op.child.get();
}

template<>
void TreeChildrenIterator::Iterate(
  const PipelineRenderNode& op,
  const std::function<void(const PipelineRenderNode& child)>& callback) {
  if (op.child && !HidesChildren(op)) {
    callback(*op.child);
  }
}

}  // namespace
namespace duckdb {

template<typename T>
static void GetTreeWidthHeight(const T& op, idx_t& width, idx_t& height) {
  if (!TreeChildrenIterator::HasChildren(op)) {
    width = 1;
    height = 1;
    return;
  }
  width = 0;
  height = 0;

  TreeChildrenIterator::Iterate<T>(op, [&](const T& child) {
    idx_t child_width, child_height;
    GetTreeWidthHeight<T>(child, child_width, child_height);
    width += child_width;
    height = std::max<idx_t>(height, child_height);
  });
  height++;
}

static std::unique_ptr<RenderTreeNode> CreateNode(const LogicalOperator& op) {
  return std::make_unique<RenderTreeNode>(op.GetName(), op.ParamsToValue());
}

static std::unique_ptr<RenderTreeNode> CreateNode(const PhysicalOperator& op) {
  return std::make_unique<RenderTreeNode>(op.GetName(), op.ParamsToValue());
}

static std::unique_ptr<RenderTreeNode> CreateNode(
  const PipelineRenderNode& op) {
  return CreateNode(op.op);
}

static std::unique_ptr<RenderTreeNode> CreateNode(const ProfilingNode& op) {
  auto& info = op.GetOperatorMetrics();

  auto& node_name = info.name;
  auto result =
    std::make_unique<RenderTreeNode>(node_name, info.GetExtraInfo());
  if (info.total_row_groups_to_scan > 0) {
    result->extra_text["Row Groups Scanned"] = absl::StrCat(
      info.row_groups_scanned, " / ", info.total_row_groups_to_scan);
  }
  result->extra_text[RenderTreeNode::CARDINALITY] =
    absl::StrCat(info.elements_returned);
  result->extra_text[RenderTreeNode::TIMING] =
    StringUtil::Format("%.6fs", info.time);
  return result;
}

bool RenderTreeNode::HidesEstimate(
  const InsertionOrderPreservingMap<ExplainValue>& extra_text) {
  auto estimate = extra_text.find(ESTIMATED_CARDINALITY);
  return estimate != extra_text.end() &&
         estimate->second.ToString() == HIDDEN_ESTIMATE;
}

template<typename T>
static idx_t CreateTreeRecursive(RenderTree& result, const T& op, idx_t x,
                                 idx_t y, bool& hides_estimate) {
  auto node = CreateNode(op);
  hides_estimate = RenderTreeNode::HidesEstimate(node->extra_text);

  idx_t width = 0;
  // render the children of this node
  TreeChildrenIterator::Iterate<T>(op, [&](const T& child) {
    auto child_x = x + width;
    auto child_y = y + 1;
    node->AddChildPosition(child_x, child_y);
    bool child_hides_estimate = false;
    width += CreateTreeRecursive<T>(result, child, child_x, child_y,
                                    child_hides_estimate);
    hides_estimate = hides_estimate || child_hides_estimate;
  });
  if (hides_estimate) {
    node->extra_text.erase(RenderTreeNode::ESTIMATED_CARDINALITY);
  }
  result.SetNode(x, y, std::move(node));
  return std::max<idx_t>(width, 1);
}

template<typename T>
static std::unique_ptr<RenderTree> CreateTree(const T& op) {
  idx_t width, height;
  GetTreeWidthHeight<T>(op, width, height);

  auto result = std::make_unique<RenderTree>(width, height);

  // now fill in the tree
  bool hides_estimate = false;
  CreateTreeRecursive<T>(*result, op, 0, 0, hides_estimate);
  return result;
}

RenderTree::RenderTree(idx_t width_p, idx_t height_p)
  : width(width_p), height(height_p) {
  nodes = std::make_unique<std::unique_ptr<RenderTreeNode>[]>((width + 1) *
                                                              (height + 1));
}

optional_ptr<RenderTreeNode> RenderTree::GetNode(idx_t x, idx_t y) {
  if (x >= width || y >= height) {
    return nullptr;
  }
  return nodes[GetPosition(x, y)].get();
}

idx_t RenderTree::GetPosition(idx_t x, idx_t y) { return y * width + x; }

void RenderTree::SetNode(idx_t x, idx_t y,
                         std::unique_ptr<RenderTreeNode> node) {
  nodes[GetPosition(x, y)] = std::move(node);
}

std::unique_ptr<RenderTree> RenderTree::CreateRenderTree(
  const LogicalOperator& op) {
  return CreateTree<LogicalOperator>(op);
}

std::unique_ptr<RenderTree> RenderTree::CreateRenderTree(
  const PhysicalOperator& op) {
  return CreateTree<PhysicalOperator>(op);
}

std::unique_ptr<RenderTree> RenderTree::CreateRenderTree(
  const ProfilingNode& op) {
  return CreateTree<ProfilingNode>(op);
}

static ExplainNode WithoutTimings(const ExplainNode& node);

static ExplainValue WithoutTimings(const ExplainValue& value) {
  if (!value.IsStructured()) {
    return value;
  }
  auto node = WithoutTimings(value.Structured());
  return value.IsSection() ? ExplainValue::Section(std::move(node))
                           : ExplainValue{std::move(node)};
}

static InsertionOrderPreservingMap<ExplainValue> WithoutTimings(
  const InsertionOrderPreservingMap<ExplainValue>& values) {
  InsertionOrderPreservingMap<ExplainValue> result;
  for (const auto& [key, value] : values) {
    if (!value.IsTiming()) {
      result[key] = WithoutTimings(value);
    }
  }
  return result;
}

static ExplainNode WithoutTimings(const ExplainNode& node) {
  ExplainNode result{node.label};
  result.attributes = WithoutTimings(node.attributes);
  result.children.reserve(node.children.size());
  for (const auto& child : node.children) {
    result.children.push_back(WithoutTimings(child));
  }
  return result;
}

void RenderTreeNode::LeaveOut(
  InsertionOrderPreservingMap<ExplainValue>& extra_text,
  const ExplainParts& parts) {
  if (!parts.costs) {
    extra_text.erase(ESTIMATED_CARDINALITY);
  }
  if (!parts.timing) {
    extra_text.erase(TIMING);
    extra_text = WithoutTimings(extra_text);
  }
}

void RenderTree::LeaveOut(const ExplainParts& parts) {
  for (const auto& node : std::span{nodes.get(), width * height}) {
    if (node) {
      RenderTreeNode::LeaveOut(node->extra_text, parts);
    }
  }
}

void RenderTree::SanitizeKeyNames() {
  for (idx_t i = 0; i < width * height; i++) {
    if (!nodes[i]) {
      continue;
    }
    InsertionOrderPreservingMap<ExplainValue> new_map;
    for (auto& entry : nodes[i]->extra_text) {
      auto key = entry.first;
      if (absl::StartsWith(key, "__")) {
        absl::StrReplaceAll({{"__", ""}}, &key);
        absl::StrReplaceAll({{"_", " "}}, &key);
        key = StringUtil::Title(key);
      }
      auto& value = entry.second;
      new_map.insert(std::make_pair(key, value));
    }
    nodes[i]->extra_text = std::move(new_map);
  }
}

std::unique_ptr<RenderTree> RenderTree::CreateRenderTree(
  const Pipeline& pipeline) {
  auto operators = pipeline.GetOperators();
  D_ASSERT(!operators.empty());
  std::unique_ptr<PipelineRenderNode> node;
  for (auto& op : operators) {
    auto new_node = std::make_unique<PipelineRenderNode>(op.get());
    new_node->child = std::move(node);
    node = std::move(new_node);
  }
  return CreateTree<PipelineRenderNode>(*node);
}

}  // namespace duckdb
