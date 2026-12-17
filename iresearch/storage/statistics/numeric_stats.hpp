//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/statistics/numeric_stats.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/common/enums/filter_propagate_result.hpp"
#include "iresearch/common/operator/comparison_operators.hpp"
#include "iresearch/common/type_util.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/storage/statistics/numeric_stats_union.hpp"
#include "iresearch/common/array_ptr.hpp"

#include <cmath>
#include <type_traits>

namespace duckdb {
class BaseStatistics;
struct SelectionVector;
class Vector;
class Value;

struct NumericStatsData {
	//! Whether or not the value has a max value
	bool has_min;
	//! Whether or not the segment has a min value
	bool has_max;
	//! The minimum value of the segment
	NumericValueUnion min;
	//! The maximum value of the segment
	NumericValueUnion max;
};

struct NumericStats {
	//! Unknown statistics - i.e. "has_min" is false, "has_max" is false
	DUCKDB_API static BaseStatistics CreateUnknown(LogicalType type);
	//! Empty statistics - min and max are initialized to the domain's maximum and minimum
	DUCKDB_API static BaseStatistics CreateEmpty(LogicalType type);

	//! Returns true if the stats has a constant value
	DUCKDB_API static bool IsConstant(const BaseStatistics &stats);
	//! Returns true if the stats has both a min and max value defined
	DUCKDB_API static bool HasMinMax(const BaseStatistics &stats);
	//! Returns true if the stats has a min value defined
	DUCKDB_API static bool HasMin(const BaseStatistics &stats);
	//! Returns true if the stats has a max value defined
	DUCKDB_API static bool HasMax(const BaseStatistics &stats);
	//! Returns the min value - throws an exception if there is no min value
	DUCKDB_API static Value Min(const BaseStatistics &stats);
	//! Returns the max value - throws an exception if there is no max value
	DUCKDB_API static Value Max(const BaseStatistics &stats);
	DUCKDB_API static bool TryCastRange(const BaseStatistics &stats, double &min, double &max);
	DUCKDB_API static bool TryCastRange(const BaseStatistics &stats, hugeint_t &min, hugeint_t &max);
	//! Sets the min value of the statistics
	DUCKDB_API static void SetMin(BaseStatistics &stats, const Value &val);
	//! Sets the max value of the statistics
	DUCKDB_API static void SetMax(BaseStatistics &stats, const Value &val);

	template <class T>
	static void SetMax(BaseStatistics &stats, T val) {
		auto &nstats = GetDataUnsafe(stats);
		nstats.has_max = true;
		nstats.max.GetReferenceUnsafe<T>() = val;
	}

	template <class T>
	static void SetMin(BaseStatistics &stats, T val) {
		auto &nstats = GetDataUnsafe(stats);
		nstats.has_min = true;
		nstats.min.GetReferenceUnsafe<T>() = val;
	}

	//! Check whether or not a given comparison with a constant could possibly be satisfied by rows given the statistics
	DUCKDB_API static FilterPropagateResult CheckZonemap(const BaseStatistics &stats, ExpressionType comparison_type,
	                                                     array_ptr<const Value> constants);

	template <class T>
	static FilterPropagateResult CheckRange(ExpressionType comparison, T min, T max, T constant) {
		switch (comparison) {
		case ExpressionType::COMPARE_EQUAL:
		case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
			if (Equals::Operation(constant, min) && Equals::Operation(constant, max)) {
				return FilterPropagateResult::FILTER_ALWAYS_TRUE;
			}
			if (LessThan::Operation(constant, min) || GreaterThan::Operation(constant, max)) {
				return FilterPropagateResult::FILTER_ALWAYS_FALSE;
			}
			return FilterPropagateResult::NO_PRUNING_POSSIBLE;
		case ExpressionType::COMPARE_NOTEQUAL:
		case ExpressionType::COMPARE_DISTINCT_FROM:
			if (LessThan::Operation(constant, min) || GreaterThan::Operation(constant, max)) {
				return FilterPropagateResult::FILTER_ALWAYS_TRUE;
			}
			if (Equals::Operation(constant, min) && Equals::Operation(constant, max)) {
				return FilterPropagateResult::FILTER_ALWAYS_FALSE;
			}
			return FilterPropagateResult::NO_PRUNING_POSSIBLE;
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			if (GreaterThanEquals::Operation(min, constant)) {
				return FilterPropagateResult::FILTER_ALWAYS_TRUE;
			}
			return GreaterThanEquals::Operation(max, constant) ? FilterPropagateResult::NO_PRUNING_POSSIBLE
			                                                   : FilterPropagateResult::FILTER_ALWAYS_FALSE;
		case ExpressionType::COMPARE_GREATERTHAN:
			if (GreaterThan::Operation(min, constant)) {
				return FilterPropagateResult::FILTER_ALWAYS_TRUE;
			}
			return GreaterThan::Operation(max, constant) ? FilterPropagateResult::NO_PRUNING_POSSIBLE
			                                             : FilterPropagateResult::FILTER_ALWAYS_FALSE;
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
			if (LessThanEquals::Operation(max, constant)) {
				return FilterPropagateResult::FILTER_ALWAYS_TRUE;
			}
			return LessThanEquals::Operation(min, constant) ? FilterPropagateResult::NO_PRUNING_POSSIBLE
			                                                : FilterPropagateResult::FILTER_ALWAYS_FALSE;
		case ExpressionType::COMPARE_LESSTHAN:
			if (LessThan::Operation(max, constant)) {
				return FilterPropagateResult::FILTER_ALWAYS_TRUE;
			}
			return LessThan::Operation(min, constant) ? FilterPropagateResult::NO_PRUNING_POSSIBLE
			                                          : FilterPropagateResult::FILTER_ALWAYS_FALSE;
		default:
			return FilterPropagateResult::NO_PRUNING_POSSIBLE;
		}
	}

	//! Whether the constants cover every value in [min, max] - only meaningful for integral types
	static bool ConstantsCoverRange(const BaseStatistics &stats, array_ptr<const Value> constants);

	DUCKDB_API static void Merge(BaseStatistics &stats, const BaseStatistics &other_p);
	DUCKDB_API static void ClampMin(BaseStatistics &stats, const BaseStatistics &other);
	DUCKDB_API static void ClampMax(BaseStatistics &stats, const BaseStatistics &other);

	DUCKDB_API static void Serialize(const BaseStatistics &stats, Serializer &serializer);
	DUCKDB_API static void Deserialize(Deserializer &deserializer, BaseStatistics &stats);

	DUCKDB_API static child_list_t<Value> ToStruct(const BaseStatistics &stats);

	template <class T>
	static inline void UpdateValue(T new_value, T &min, T &max) {
		min = LessThan::Operation(new_value, min) ? new_value : min;
		max = GreaterThan::Operation(new_value, max) ? new_value : max;
		if constexpr (std::is_floating_point_v<T>) {
			// -0.0 == 0.0: prefer -0.0 as min and 0.0 as max so IsConstant can detect mixed zeros
			if (new_value == T(0)) {
				if (std::signbit(new_value)) {
					min = min == T(0) ? new_value : min;
				} else {
					max = max == T(0) ? new_value : max;
				}
			}
		}
	}
	template <class T>
	static inline void Update(NumericStatsData &nstats, T new_value) {
		UpdateValue<T>(new_value, nstats.min.GetReferenceUnsafe<T>(), nstats.max.GetReferenceUnsafe<T>());
	}

	static void Verify(const BaseStatistics &stats, const Vector &vector, const SelectionVector &sel, idx_t count);

	template <class T>
	static T GetMin(const BaseStatistics &stats) {
		if (!HasMin(stats)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("GetMin() called on statistics that does not have min"));
		}
		return GetMinUnsafe<T>(stats);
	}
	template <class T>
	static T GetMax(const BaseStatistics &stats) {
		if (!HasMax(stats)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("GetMax() called on statistics that does not have max"));
		}
		return GetMaxUnsafe<T>(stats);
	}
	template <class T>
	static T GetMinUnsafe(const BaseStatistics &stats) {
		return Load<T>(const_data_ptr_cast(&GetBoundUnsafe(stats, true, GetTypeId<T>(), sizeof(T)).value_));
	}
	template <class T>
	static T GetMaxUnsafe(const BaseStatistics &stats) {
		return Load<T>(const_data_ptr_cast(&GetBoundUnsafe(stats, false, GetTypeId<T>(), sizeof(T)).value_));
	}

private:
	static NumericStatsData &GetDataUnsafe(BaseStatistics &stats);
	static const NumericStatsData &GetDataUnsafe(const BaseStatistics &stats);
	static const NumericValueUnion &GetBoundUnsafe(const BaseStatistics &stats, bool min, PhysicalType type,
	                                               idx_t size);
	static Value MinOrNull(const BaseStatistics &stats);
	static Value MaxOrNull(const BaseStatistics &stats);
	template <class T>
	static void TemplatedVerify(const BaseStatistics &stats, const Vector &vector, const SelectionVector &sel,
	                            idx_t count);
};

} // namespace duckdb
