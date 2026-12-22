//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/graphviz_tree_renderer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/constants.hpp"
#include <vector>
#include "server/execution/explain/tree_renderer/tree_renderer.hpp"
#include "server/execution/explain/render_tree.hpp"

namespace duckdb {
class LogicalOperator;
class PhysicalOperator;
class Pipeline;
struct PipelineRenderNode;

class GRAPHVIZTreeRenderer : public TreeRenderer {
public:
	explicit GRAPHVIZTreeRenderer() {
	}
	~GRAPHVIZTreeRenderer() override {
	}

public:
	void Render(const ProfilingNode &op, BaseTreeRenderer &ss) override;

	void ToStreamInternal(RenderTree &root, BaseTreeRenderer &ss) override;

	std::string RenderProfilerDisabled() override;
};

} // namespace duckdb
