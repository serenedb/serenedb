//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/matcher/function_matcher.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/planner/expression.hpp"

#include <absl/algorithm/container.h>

namespace duckdb {

//! Matches the overloads of some functions whose first arguments have the given types, LogicalTypeId::ANY for any type
class FunctionMatcher {
public:
	FunctionMatcher(std::span<const std::string_view> names, std::span<const LogicalTypeId> arguments) {
		_overloads.emplace_back(std::vector(names.begin(), names.end()), std::vector(arguments.begin(), arguments.end()));
	}

	FunctionMatcher &&Or(std::span<const std::string_view> names, std::span<const LogicalTypeId> arguments) && {
		_overloads.emplace_back(std::vector(names.begin(), names.end()), std::vector(arguments.begin(), arguments.end()));
		return std::move(*this);
	}

	bool MatchName(const Identifier &name) const {
		return absl::c_any_of(_overloads, [&](const Overloads &overloads) { return overloads.Named(name); });
	}

	bool Match(const Identifier &name, std::span<const std::unique_ptr<Expression>> arguments) const {
		return absl::c_any_of(_overloads, [&](const Overloads &overloads) {
			return overloads.Take(arguments) && overloads.Named(name);
		});
	}

private:
	struct Overloads {
		std::vector<std::string_view> names;
		std::vector<LogicalTypeId> types;

		bool Named(const Identifier &name) const {
			return absl::c_any_of(names, [&](std::string_view known) { return name == known; });
		}

		bool Take(std::span<const std::unique_ptr<Expression>> arguments) const {
			return arguments.size() >= types.size() &&
			       absl::c_equal(types, arguments.first(types.size()),
			                     [](LogicalTypeId type, const std::unique_ptr<Expression> &argument) {
				                     return type == LogicalTypeId::ANY || type == argument->GetReturnType().id();
			                     });
		}
	};

	std::vector<Overloads> _overloads;
};

} // namespace duckdb
