#include "iresearch/parser/query_node/copy_query_node.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/parsed_data/copy_info.hpp"

#include <absl/strings/match.h>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

CopyQueryNode::CopyQueryNode(std::unique_ptr<ParseInfo> info_p)
    : QueryNode(QueryNodeType::COPY_QUERY_NODE), info(irs::utils::downCast<CopyInfo>(std::move(info_p))) {
}

CopyQueryNode::~CopyQueryNode() = default;

std::string CopyQueryNode::ToString() const {
	D_ASSERT(info);
	auto result = info->ToString();
	if (absl::EndsWith(result, ";")) {
		result.pop_back();
	}
	return result;
}

bool CopyQueryNode::Equals(const QueryNode *other_p) const {
	if (this == other_p) {
		return true;
	}
	if (!QueryNode::Equals(other_p)) {
		return false;
	}
	auto &other = other_p->Cast<CopyQueryNode>();
	return info->Equals(*other.info);
}

std::unique_ptr<QueryNode> CopyQueryNode::Copy() const {
	auto result = std::make_unique<CopyQueryNode>(info->Copy());
	CopyProperties(*result);
	return std::move(result);
}

} // namespace duckdb
