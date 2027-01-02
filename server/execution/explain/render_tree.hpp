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

#pragma once

#include <memory>
#include <string>
#include <vector>

#include "iresearch/utils/containers/insertion_order_preserving_map.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/execution/explain/value.hpp"
#include "server/session/profiler/print_format.hpp"

namespace duckdb {

class LogicalOperator;
class PhysicalOperator;
class Pipeline;
class ProfilingNode;

struct RenderTreeNode {
 public:
  static constexpr const char* CARDINALITY = "__cardinality__";
  static constexpr const char* ESTIMATED_CARDINALITY =
    "__estimated_cardinality__";
  static constexpr const char* HIDDEN_ESTIMATE = "???";
  static constexpr const char* TIMING = "__timing__";

 public:
  struct Coordinate {
   public:
    Coordinate(idx_t x, idx_t y) : x(x), y(y) {}

   public:
    idx_t x;
    idx_t y;
  };
  RenderTreeNode(const std::string& name,
                 InsertionOrderPreservingMap<ExplainValue> extra_text)
    : name(name), extra_text(std::move(extra_text)) {}

 public:
  void AddChildPosition(idx_t x, idx_t y) {
    child_positions.emplace_back(x, y);
  }
  static bool HidesEstimate(
    const InsertionOrderPreservingMap<ExplainValue>& extra_text);
  static void LeaveOut(InsertionOrderPreservingMap<ExplainValue>& extra_text,
                       const ExplainParts& parts);

 public:
  std::string name;
  InsertionOrderPreservingMap<ExplainValue> extra_text;
  std::vector<Coordinate> child_positions;
};

struct RenderTree {
  RenderTree(idx_t width, idx_t height);

  std::unique_ptr<std::unique_ptr<RenderTreeNode>[]> nodes;
  idx_t width;
  idx_t height;

 public:
  static std::unique_ptr<RenderTree> CreateRenderTree(
    const LogicalOperator& op);
  static std::unique_ptr<RenderTree> CreateRenderTree(
    const PhysicalOperator& op);
  static std::unique_ptr<RenderTree> CreateRenderTree(const ProfilingNode& op);
  static std::unique_ptr<RenderTree> CreateRenderTree(const Pipeline& op);

 public:
  optional_ptr<RenderTreeNode> GetNode(idx_t x, idx_t y);
  void SetNode(idx_t x, idx_t y, std::unique_ptr<RenderTreeNode> node) {
    nodes[GetPosition(x, y)] = std::move(node);
  }
  void SanitizeKeyNames();
  //! An internal key such as "__some_metric__" is shown as "Some Metric", every
  //! other key as it is
  static std::string DisplayKey(const std::string& key);
  void LeaveOut(const ExplainParts& parts);

 private:
  idx_t GetPosition(idx_t x, idx_t y) { return y * width + x; }
};

}  // namespace duckdb
