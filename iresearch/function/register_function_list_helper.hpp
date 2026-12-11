//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/register_function_list_helper.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/main/config.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>

namespace duckdb {

static void FillFunctionParameters(FunctionDescription &function_description, const char *function_name,
                                   vector<string> &parameters) {
	for (string &parameter : parameters) {
		vector<string> parameter_name_type = absl::StrSplit(parameter, "::", absl::SkipEmpty());
		if (parameter_name_type.empty()) {
			parameter_name_type.push_back(parameter);
		}
		if (parameter_name_type.size() == 1) {
			function_description.parameter_names.push_back(std::move(parameter_name_type[0]));
			function_description.parameter_types.push_back(LogicalType::ANY);
		} else if (parameter_name_type.size() == 2) {
			function_description.parameter_names.push_back(std::move(parameter_name_type[0]));
			function_description.parameter_types.push_back(DBConfig::ParseLogicalType(parameter_name_type[1]));
		} else {
			throw InternalException("Ill formed function variant for function '%s'", function_name);
		}
	}
}

static vector<string> GetExamplesForFunctionAlias(const Identifier &function_name, const Identifier &alias_of,
                                                  vector<string> &all_examples) {
	vector<string> filtered_examples;
	auto &function_name_str = function_name.GetIdentifierName();
	auto &alias_of_str = alias_of.GetIdentifierName();
	bool is_operator = (!function_name_str.empty() && !(function_name_str[0] >= 'a' && function_name_str[0] <= 'z') &&
	                    !(function_name_str[0] >= 'A' && function_name_str[0] <= 'Z'));
	bool alias_of_is_operator = (!alias_of_str.empty() && !(alias_of_str[0] >= 'a' && alias_of_str[0] <= 'z') &&
	                             !(alias_of_str[0] >= 'A' && alias_of_str[0] <= 'Z'));
	// select examples with matching function name
	for (string &example : all_examples) {
		if (example.compare(0, function_name_str.size(), function_name_str) == 0 ||
		    (is_operator && example.find(function_name_str) != string::npos)) {
			filtered_examples.emplace_back(std::move(example));
		}
	}
	// fallback 1: create fitting examples by replacing canonical name by function_name
	if (filtered_examples.empty() && !alias_of.empty() && !alias_of_is_operator && !is_operator) {
		for (string &example : all_examples) {
			if (example.compare(0, alias_of_str.size(), alias_of_str) == 0) {
				filtered_examples.emplace_back(
				    absl::StrCat(function_name_str, std::string_view(example).substr(alias_of_str.size())));
			}
		}
	}
	// fallback 2: use available examples anyway
	if (filtered_examples.empty()) {
		filtered_examples = std::move(all_examples);
	}
	return filtered_examples;
}

template <class FunctionDefinition, class T>
static void FillFunctionDescriptions(const FunctionDefinition &function, T &info) {
	vector<std::string_view> variants = absl::StrSplit(function.parameters, '\1');
	vector<std::string_view> descriptions = absl::StrSplit(function.description, '\1');
	vector<std::string_view> examples = absl::StrSplit(function.example, '\1');
	vector<std::string_view> categories = absl::StrSplit(function.categories, '\1');
	for (auto *fields : {&descriptions, &examples, &categories}) {
		if (fields->back().empty()) {
			fields->pop_back();
		}
	}

	if (variants.size() > 1 && variants.back().empty()) {
		variants.pop_back();
	}

	for (idx_t variant_index = 0; variant_index < variants.size(); variant_index++) {
		FunctionDescription function_description;
		// parameter_names and parameter_types
		vector<string> parameters = StringUtil::SplitWithParentheses(variants[variant_index], ',');
		FillFunctionParameters(function_description, function.name, parameters);
		// description
		if (descriptions.size() == variants.size()) {
			function_description.description = descriptions[variant_index];
		} else if (descriptions.size() == 1) {
			function_description.description = descriptions[0];
		} else if (!descriptions.empty()) {
			throw InternalException("Incorrect number of function descriptions for function '%s'", function.name);
		}
		// examples
		std::string_view variant_example_list;
		if (examples.size() == variants.size()) {
			variant_example_list = examples[variant_index];
		} else if (examples.size() == 1) {
			variant_example_list = examples[0];
		} else if (!examples.empty()) {
			throw InternalException("Incorrect number of function examples for function '%s'", function.name);
		}
		vector<string> variant_examples = absl::StrSplit(variant_example_list, '\2');
		if (variant_examples.back().empty()) {
			variant_examples.pop_back();
		}
		function_description.examples = GetExamplesForFunctionAlias(function.name, info.alias_of, variant_examples);
		// categories
		std::string_view variant_categories;
		if (variant_index < categories.size()) {
			variant_categories = categories[variant_index];
		} else if (categories.size() == 1) {
			variant_categories = categories[0];
		}
		vector<string> category_list = absl::StrSplit(variant_categories, ',');
		if (category_list.back().empty()) {
			category_list.pop_back();
		}
		function_description.categories = std::move(category_list);
		info.descriptions.push_back(std::move(function_description));
	}
}

} // namespace duckdb
