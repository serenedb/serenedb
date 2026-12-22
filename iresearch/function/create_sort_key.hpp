//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/create_sort_key.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/enums/order_type.hpp"
#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/string_type.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_replace.h>

namespace duckdb {

struct OrderModifiers {
	OrderModifiers(OrderType order_type, OrderByNullType null_type) : order_type(order_type), null_type(null_type) {
	}

	OrderType order_type;
	OrderByNullType null_type;

	bool operator==(const OrderModifiers &other) const {
		return order_type == other.order_type && null_type == other.null_type;
	}

	static OrderModifiers Parse(const std::string &val) {
		auto lcase = absl::StrReplaceAll(absl::AsciiStrToLower(val), {{"_", " "}});
		OrderType order_type;
		if (absl::StartsWith(lcase, "asc")) {
			order_type = OrderType::ASCENDING;
		} else if (absl::StartsWith(lcase, "desc")) {
			order_type = OrderType::DESCENDING;
		} else {
			throw BinderException("create_sort_key modifier must start with either ASC or DESC");
		}
		OrderByNullType null_type;
		if (absl::EndsWith(lcase, "nulls first")) {
			null_type = OrderByNullType::NULLS_FIRST;
		} else if (absl::EndsWith(lcase, "nulls last")) {
			null_type = OrderByNullType::NULLS_LAST;
		} else {
			throw BinderException("create_sort_key modifier must end with either NULLS FIRST or NULLS LAST");
		}
		return OrderModifiers(order_type, null_type);
	}
};

struct CreateSortKeyHelpers {
	static void CreateSortKey(DataChunk &input, const std::vector<OrderModifiers> &modifiers, Vector &result,
	                          idx_t stride = 1);
	static void CreateSortKey(DataChunk &input, const std::vector<OrderModifiers> &modifiers, data_ptr_t *targets,
	                          std::vector<idx_t> &offsets);
	static idx_t CreateSortKey(const LogicalType &type, const_data_ptr_t value, OrderModifiers modifiers,
	                           data_ptr_t result);
	static void CreateSortKey(const Vector &input, OrderModifiers modifiers, Vector &result);
	static void CreateSortKey(const Vector &input, idx_t count, OrderModifiers modifiers, Vector &result);
	static bool IsNullSortKey(const_data_ptr_t data, OrderByNullType null_order);
	static idx_t DecodeSortKey(string_t sort_key, Vector &result, idx_t result_idx, OrderModifiers modifiers);
	static void DecodeSortKey(string_t sort_key, DataChunk &result, idx_t result_idx,
	                          const std::vector<OrderModifiers> &modifiers);
	static void DecodeSortKeys(const Vector &sort_keys, idx_t count, const std::vector<OrderModifiers> &modifiers,
	                           std::vector<Vector> &result);
	static void CreateSortKeyWithValidity(const Vector &input, Vector &result, const OrderModifiers &modifiers);
	static void CreateSortKeyWithValidity(const Vector &input, Vector &result, const OrderModifiers &modifiers,
	                                      idx_t count);
};

} // namespace duckdb
