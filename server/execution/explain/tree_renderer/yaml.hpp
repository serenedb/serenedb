#pragma once

#include "server/execution/explain/tree_renderer/tree_renderer.hpp"
#include "server/execution/explain/render_tree.hpp"

namespace duckdb {
class LogicalOperator;
class PhysicalOperator;
class Pipeline;
struct PipelineRenderNode;

class YAMLTreeRenderer : public TreeRenderer {
public:
	explicit YAMLTreeRenderer() {
	}
	~YAMLTreeRenderer() override {
	}

public:
	void Render(const ProfilingNode &op, BaseTreeRenderer &ss) override;

	void ToStreamInternal(RenderTree &root, BaseTreeRenderer &ss) override;
	bool UsesRawKeyNames() override {
		return false;
	}

private:
	void RenderRecursive(RenderTree &node, BaseTreeRenderer &ss, idx_t depth, idx_t x, idx_t y);
};

} // namespace duckdb
