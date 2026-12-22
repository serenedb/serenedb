//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/combine_types_rule.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/types/logical_type.hpp"

namespace duckdb {
class CastFunctionSet;

class LogicalTypeResolver {
public:
	explicit LogicalTypeResolver(optional_ptr<CastFunctionSet> casts_p) : casts(casts_p) {
	}
	virtual ~LogicalTypeResolver() = default;

	virtual bool Operation(const LogicalType &left, const LogicalType &right, LogicalType &result) = 0;

public:
	optional_ptr<CastFunctionSet> casts;
};

typedef bool (*combine_types_rule_function_t)(LogicalTypeResolver &resolver, const LogicalType &left,
                                              const LogicalType &right, LogicalType &result);

struct CombineTypesRule {
	bool (*matches)(const LogicalType &left, const LogicalType &right); // order-insensitive in (left, right)
	combine_types_rule_function_t function;
};

//! The built-in combine rules, used to seed CastFunctionSet and as the fallback when there is no set
const std::vector<CombineTypesRule> &DefaultCombineTypesRules();

} // namespace duckdb
