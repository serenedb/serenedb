//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/mermaid_tree_renderer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/tree_renderer.hpp"
#include "iresearch/common/render_tree.hpp"

namespace duckdb {
class LogicalOperator;
class PhysicalOperator;
class Pipeline;
struct PipelineRenderNode;

class MermaidTreeRenderer : public TreeRenderer {
public:
	explicit MermaidTreeRenderer() {
	}
	~MermaidTreeRenderer() override {
	}

public:
	void Render(const ProfilingNode &op, BaseTreeRenderer &ss) override;

	void ToStreamInternal(RenderTree &root, BaseTreeRenderer &ss) override;

	string RenderProfilerDisabled() override;
};

} // namespace duckdb
