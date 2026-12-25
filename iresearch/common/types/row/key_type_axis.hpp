//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/types/row/key_type_axis.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/types.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/formats/column/codecs/numeric_axis.hpp"
#include "iresearch/utils/dispatch.hpp"

namespace duckdb {

template <PhysicalType K>
struct KeyTypeOf : irs::codecs::NumericOf<K> {};

template <>
struct KeyTypeOf<PhysicalType::BOOL> {
	using Type = bool;
};

template <>
struct KeyTypeOf<PhysicalType::VARCHAR> {
	using Type = string_t;
};

template <PhysicalType... KEYS>
struct KeyTypeAxis : irs::Axis<KEYS...> {
	static constexpr PhysicalType Of(const PhysicalType type) noexcept {
		return type;
	}
	static constexpr bool Contains(const PhysicalType type) noexcept {
		return ((type == KEYS) || ...);
	}
	template <PhysicalType K, class F>
	IRS_FORCE_INLINE static decltype(auto) Call(F &&f) {
		return std::forward<F>(f).template operator()<typename KeyTypeOf<K>::Type>();
	}
};

template <PhysicalType... EXTRA>
using FixedKeyTypeAxis =
    KeyTypeAxis<PhysicalType::BOOL, PhysicalType::INT8, PhysicalType::INT16, PhysicalType::INT32, PhysicalType::INT64,
                PhysicalType::INT128, PhysicalType::UINT8, PhysicalType::UINT16, PhysicalType::UINT32,
                PhysicalType::UINT64, PhysicalType::UINT128, EXTRA...>;

using HashIdentifiedTypes =
    KeyTypeAxis<PhysicalType::BOOL, PhysicalType::INT8, PhysicalType::INT16, PhysicalType::INT32, PhysicalType::INT64,
                PhysicalType::UINT8, PhysicalType::UINT16, PhysicalType::UINT32, PhysicalType::UINT64,
                PhysicalType::FLOAT, PhysicalType::DOUBLE>;

} // namespace duckdb
