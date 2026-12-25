#include "iresearch/common/tree_delete.hpp"

#include "iresearch/common/stack_depth.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/parser/tableref.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

namespace {

struct PendingDelete {
	void *node;
	void (*destroy)(void *node);
};

thread_local std::vector<PendingDelete> *pending_deletes = nullptr;

void DeleteIteratively(PendingDelete entry) noexcept {
	if (pending_deletes) {
		pending_deletes->push_back(entry);
		return;
	}
	std::vector<PendingDelete> pending {entry};
	pending_deletes = &pending;
	while (!pending.empty()) {
		auto next = pending.back();
		pending.pop_back();
		next.destroy(next.node);
	}
	pending_deletes = nullptr;
}

template <class NODE>
void Destroy(void *node) noexcept {
	delete static_cast<NODE *>(node);
}

template <class NODE>
void DeleteNode(NODE *node) noexcept {
	if (!StackDepth::Exceeded()) {
		delete node;
		return;
	}
	DeleteIteratively({node, Destroy<NODE>});
}

} // namespace

void DeleteTree(Expression *node) noexcept {
	DeleteNode(node);
}

void DeleteTree(LogicalOperator *node) noexcept {
	DeleteNode(node);
}

void DeleteTree(ParsedExpression *node) noexcept {
	DeleteNode(node);
}

void DeleteTree(QueryNode *node) noexcept {
	DeleteNode(node);
}

void DeleteTree(TableRef *node) noexcept {
	DeleteNode(node);
}

} // namespace duckdb
