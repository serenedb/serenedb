#include "iresearch/common/tree_renderer/json_tree_renderer.hpp"

#include "iresearch/common/pair.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "iresearch/execution/operator/join/physical_delim_join.hpp"
#include "iresearch/execution/operator/scan/physical_positional_scan.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/parallel/pipeline.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "utf8proc_wrapper.hpp"

#include "iresearch/common/json_document.hpp"

#include <sstream>

namespace duckdb {

string JSONTreeRenderer::ToString(const LogicalOperator &op) {
	StringTreeRenderer ss;
	Render(op, ss);
	return ss.str();
}

string JSONTreeRenderer::ToString(const PhysicalOperator &op) {
	StringTreeRenderer ss;
	Render(op, ss);
	return ss.str();
}

string JSONTreeRenderer::ToString(const ProfilingNode &op) {
	StringTreeRenderer ss;
	Render(op, ss);
	return ss.str();
}

string JSONTreeRenderer::ToString(const Pipeline &op) {
	StringTreeRenderer ss;
	Render(op, ss);
	return ss.str();
}

void JSONTreeRenderer::Render(const LogicalOperator &op, BaseTreeRenderer &ss) {
	auto tree = RenderTree::CreateRenderTree(op);
	ToStream(*tree, ss);
}

void JSONTreeRenderer::Render(const PhysicalOperator &op, BaseTreeRenderer &ss) {
	auto tree = RenderTree::CreateRenderTree(op);
	ToStream(*tree, ss);
}

void JSONTreeRenderer::Render(const ProfilingNode &op, BaseTreeRenderer &ss) {
	auto tree = RenderTree::CreateRenderTree(op);
	ToStream(*tree, ss);
}

void JSONTreeRenderer::Render(const Pipeline &op, BaseTreeRenderer &ss) {
	auto tree = RenderTree::CreateRenderTree(op);
	ToStream(*tree, ss);
}

static void RenderExplainNode(JSONStringWriter &writer, const ExplainNode &node) {
	writer.StartObject();
	if (!node.label.empty()) {
		writer.Key("name");
		writer.String(node.label);
	}
	for (auto &attr : node.attributes) {
		writer.Key(attr.first);
		writer.String(attr.second.ToString());
	}
	if (!node.children.empty()) {
		writer.Key("children");
		writer.StartArray();
		for (auto &child : node.children) {
			RenderExplainNode(writer, child);
		}
		writer.EndArray();
	}
	writer.EndObject();
}

static void RenderRecursive(JSONStringWriter &writer, RenderTree &tree, idx_t x, idx_t y) {
	auto node_p = tree.GetNode(x, y);
	D_ASSERT(node_p);
	auto &node = *node_p;

	writer.StartObject();
	writer.Key("name");
	writer.String(node.name);
	writer.Key("children");
	writer.StartArray();
	for (auto &child_pos : node.child_positions) {
		RenderRecursive(writer, tree, child_pos.x, child_pos.y);
	}
	writer.EndArray();
	writer.Key("extra_info");
	writer.StartObject();
	for (auto &it : node.extra_text) {
		auto &key = it.first;
		auto &value = it.second;
		writer.Key(key);
		if (value.IsStructured()) {
			RenderExplainNode(writer, value.Structured());
			continue;
		}
		auto splits = StringUtil::Split(value.Scalar(), "\n");
		if (splits.size() > 1) {
			writer.StartArray();
			for (auto &split : splits) {
				writer.String(split);
			}
			writer.EndArray();
		} else {
			writer.String(value.Scalar());
		}
	}
	writer.EndObject();
	writer.EndObject();
}

void JSONTreeRenderer::ToStreamInternal(RenderTree &root, BaseTreeRenderer &ss) {
	JSONStringWriter writer(JSONWriteFlags::ALLOW_INF_AND_NAN | JSONWriteFlags::PRETTY);
	writer.StartArray();
	RenderRecursive(writer, root, 0, 0);
	writer.EndArray();
	ss << writer.ToString();
}

void JSONTreeRenderer::RenderProfiler(const QueryProfiler &profiler, BaseTreeRenderer &ss) {
	// the JSON profiler output is the full query profile result tree (including query-level metrics)
	ss << profiler.ToJSON();
}

string JSONTreeRenderer::RenderProfilerDisabled() {
	return R"({
    "result": "disabled"
})";
}

} // namespace duckdb
