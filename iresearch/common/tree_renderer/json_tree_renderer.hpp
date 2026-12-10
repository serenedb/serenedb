//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/json_renderer.hpp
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

class JSONTreeRenderer : public TreeRenderer {
public:
	explicit JSONTreeRenderer() {
	}
	~JSONTreeRenderer() override {
	}

public:
	void Render(const ProfilingNode &op, BaseTreeRenderer &ss) override;

	void ToStreamInternal(RenderTree &root, BaseTreeRenderer &ss) override;

	//! Profiler JSON output: the full query profile result tree (with query-level metrics)
	void RenderProfiler(const QueryProfiler &profiler, BaseTreeRenderer &ss) override;
	string RenderProfilerDisabled() override;
};

} // namespace duckdb
