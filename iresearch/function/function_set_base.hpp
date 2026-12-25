//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/function_set_base.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/function/function.hpp"

#include <absl/algorithm/container.h>

namespace duckdb {

template <class T>
class FunctionSet {
public:
	explicit FunctionSet(Identifier name) : name(std::move(name)) { // NOLINT
	}

	//! The name of the function set
	Identifier name;

public:
	void SetName(Identifier name_p) {
		name = std::move(name_p);
	}
	//! The set of functions. The overloads are immutable and shared with every function bound from them - use
	//! ApplyToFunctions() to change them.
	std::vector<std::shared_ptr<const T>> functions;
	//! Raises the error of a call that no overload accepts, in place of the generic one; returning leaves the
	//! generic one
	void (*no_match_error)(optional_ptr<ClientContext> context, const FunctionSet<T> &functions,
	                       const std::vector<LogicalType> &arguments,
	                       const std::vector<std::pair<Identifier, LogicalType>> &named_arguments) = nullptr;

public:
	auto AddFunction(T function) & -> FunctionSet<T> & {
		AddFunction(std::make_shared<T>(std::move(function)));
		return *this;
	}
	void AddFunction(std::shared_ptr<const T> function) {
		if (IsTypeScoped(function) || functions.empty() || !IsTypeScoped(functions.back())) {
			functions.push_back(std::move(function));
			return;
		}
		functions.insert(absl::c_find_if(functions, IsTypeScoped), std::move(function));
	}
	idx_t Size() const {
		return functions.size();
	}

	const std::shared_ptr<const T> &GetFunctionByOffset(idx_t offset) const {
		D_ASSERT(offset < functions.size());
		return functions[offset];
	}

	//! Apply a modification to every overload in the set. The overloads are immutable once bound from, so each is
	//! replaced by a modified copy rather than being changed in place.
	template <class FUNC>
	void ApplyToFunctions(FUNC &&callback) {
		for (auto &function : functions) {
			auto modified = std::make_shared<T>(*function);
			callback(*modified);
			function = std::move(modified);
		}
		TypeScopedLast();
	}

	bool MergeFunctionSet(const FunctionSet<T> &new_functions, bool override = false) {
		D_ASSERT(!new_functions.functions.empty());
		for (auto &new_func : new_functions.functions) {
			bool overwritten = false;
			for (auto &func : functions) {
				// the same rule for every kind of function - see FunctionSignature::IsSameOverload
				if (new_func->GetSignature().IsSameOverload(func->GetSignature())) {
					// function overload already exists
					if (override) {
						// override it
						overwritten = true;
						func = new_func;
					} else {
						// throw an error
						return false;
					}
					break;
				}
			}
			if (!overwritten) {
				functions.push_back(new_func);
			}
		}
		TypeScopedLast();
		return true;
	}

private:
	static bool IsTypeScoped(const std::shared_ptr<const T> &function) {
		return function->GetSignature().IsTypeScoped();
	}
	void TypeScopedLast() {
		absl::c_stable_partition(functions,
		                         [](const std::shared_ptr<const T> &function) { return !IsTypeScoped(function); });
	}
};

} // namespace duckdb
