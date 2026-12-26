#include "iresearch/optimizer/matcher/function_matcher.hpp"

#include "catalog/builtin.h"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {
namespace {

using AliasMap = irs::containers::FlatHashMap<std::string_view, std::vector<std::string_view>>;

const AliasMap &Aliases() {
	static const auto aliases = [] {
		AliasMap result;
		sdb::catalog::Builtins::Get().Version().ForEach([&](const sdb::catalog::ObjectPtr &object) {
			if (!object || object->header.kind != sdb::catalog::Kind::ScalarFunction) {
				return;
			}
			const auto &function = object->As<sdb::catalog::ScalarFunctionDefinition>();
			if (!function.alias_of.empty()) {
				result[function.alias_of].push_back(object->header.name);
			}
		});
		return result;
	}();
	return aliases;
}

std::vector<std::string_view> WithAliases(std::span<const std::string_view> names) {
	std::vector<std::string_view> result(names.begin(), names.end());
	for (const auto name : names) {
		const auto aliases = Aliases().find(name);
		if (aliases == Aliases().end()) {
			continue;
		}
		for (const auto alias : aliases->second) {
			if (!absl::c_contains(result, alias)) {
				result.push_back(alias);
			}
		}
	}
	return result;
}

} // namespace

FunctionMatcher::FunctionMatcher(std::span<const std::string_view> names, std::span<const LogicalTypeId> arguments) {
	_overloads.emplace_back(WithAliases(names), std::vector(arguments.begin(), arguments.end()));
}

FunctionMatcher &&FunctionMatcher::Or(std::span<const std::string_view> names,
                                      std::span<const LogicalTypeId> arguments) && {
	_overloads.emplace_back(WithAliases(names), std::vector(arguments.begin(), arguments.end()));
	return std::move(*this);
}

} // namespace duckdb
