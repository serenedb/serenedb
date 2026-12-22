#include "server/execution/explain/tree_renderer/tree_renderer.hpp"

namespace duckdb {

void TreeRenderer::ToStream(RenderTree &root, BaseTreeRenderer &ss) {
	if (!UsesRawKeyNames()) {
		root.SanitizeKeyNames();
	}
	ToStreamInternal(root, ss);
	Finish();
}

} // namespace duckdb
