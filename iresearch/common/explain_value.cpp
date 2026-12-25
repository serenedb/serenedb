#include "iresearch/common/explain_value.hpp"

#include "iresearch/common/string_util.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

ExplainNode::ExplainNode(std::string label_p) : label(std::move(label_p)) {
}

ExplainValue::ExplainValue(ExplainNode node) : structured(std::make_shared<ExplainNode>(std::move(node))) {
}

ExplainValue ExplainValue::Timing(double seconds) {
	ExplainValue result(StringUtil::FormatTiming(seconds));
	result.timing = true;
	return result;
}

ExplainValue ExplainValue::Section(ExplainNode node) {
	ExplainValue result(std::move(node));
	result.section = true;
	return result;
}

static void FlattenExplainNode(const ExplainNode &node, idx_t depth, std::string &result) {
	std::string indent(depth * 2, ' ');
	absl::StrAppend(&result, result.empty() ? "" : "\n", indent, node.label,
	                absl::StrJoin(node.attributes, "", [&](std::string *out, const auto &attr) {
		                absl::StrAppend(out, "\n", indent, "  ", attr.first, ": ", attr.second.ToString());
	                }));
	for (auto &child : node.children) {
		FlattenExplainNode(child, depth + 1, result);
	}
}

std::string ExplainValue::ToString() const {
	if (!structured) {
		return scalar;
	}
	if (!section) {
		std::string result;
		FlattenExplainNode(*structured, 0, result);
		return result;
	}
	auto result = absl::StrJoin(structured->attributes, "\n", [](std::string *out, const auto &attr) {
		absl::StrAppend(out, attr.first, ": ", attr.second.ToString());
	});
	for (auto &child : structured->children) {
		FlattenExplainNode(child, 0, result);
	}
	return result;
}

} // namespace duckdb
