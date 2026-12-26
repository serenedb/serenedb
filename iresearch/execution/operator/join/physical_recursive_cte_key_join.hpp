////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/execution/physical_operator.hpp"

namespace duckdb {

class LogicalComparisonJoin;
class PhysicalRecursiveCTEStateScan;

//! Validated key and projection ordinals for a recursive state probe.
class RecursiveCTEKeyJoinLayout {
public:
	RecursiveCTEKeyJoinLayout(PhysicalRecursiveCTEStateScan &state_scan, PhysicalOperator &probe, bool state_on_left,
	                          std::vector<idx_t> state_key_indices, std::vector<idx_t> probe_key_indices,
	                          std::vector<ExpressionType> key_comparisons,
	                          std::vector<std::unique_ptr<Expression>> probe_key_normalizers, std::vector<idx_t> left_projection_map,
	                          std::vector<idx_t> right_projection_map);

	PhysicalRecursiveCTEStateScan &StateScan() const {
		return state_scan;
	}
	bool StateOnLeft() const {
		return state_on_left;
	}
	bool IsPartial() const;
	const std::vector<idx_t> &StateKeyIndices() const {
		return state_key_indices;
	}
	const std::vector<idx_t> &ProbeKeyIndices() const {
		return probe_key_indices;
	}
	const std::vector<ExpressionType> &KeyComparisons() const {
		return key_comparisons;
	}
	bool HasNullSafeComparisons() const {
		return has_null_safe_comparisons;
	}
	const std::vector<idx_t> &LeftProjectionMap() const {
		return left_projection_map;
	}
	const std::vector<idx_t> &RightProjectionMap() const {
		return right_projection_map;
	}
	const std::vector<idx_t> &StateKeyMap() const {
		return state_key_map;
	}
	const std::vector<idx_t> &StatePayloadMap() const {
		return state_payload_map;
	}
	const std::vector<LogicalType> &KeyTypes() const {
		return key_types;
	}
	const std::vector<LogicalType> &ProbeKeyTypes() const {
		return probe_key_types;
	}
	const std::vector<LogicalType> &RawProbeKeyTypes() const {
		return raw_probe_key_types;
	}
	const std::vector<std::unique_ptr<Expression>> &ProbeKeyNormalizers() const {
		return probe_key_normalizers;
	}
	const std::vector<LogicalType> &PayloadTypes() const {
		return payload_types;
	}

private:
	PhysicalRecursiveCTEStateScan &state_scan;
	bool state_on_left;
	bool has_null_safe_comparisons = false;
	std::vector<idx_t> state_key_indices;
	std::vector<idx_t> probe_key_indices;
	std::vector<ExpressionType> key_comparisons;
	std::vector<idx_t> left_projection_map;
	std::vector<idx_t> right_projection_map;
	std::vector<std::unique_ptr<Expression>> probe_key_normalizers;
	std::vector<idx_t> state_key_map;
	std::vector<idx_t> state_payload_map;
	std::vector<LogicalType> key_types;
	std::vector<LogicalType> probe_key_types;
	std::vector<LogicalType> raw_probe_key_types;
	std::vector<LogicalType> payload_types;
};

//! Probes a frozen USING KEY recursive state using a complete or indexed partial key.
class PhysicalRecursiveCTEKeyJoin : public CachingPhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::RECURSIVE_KEY_JOIN;

	PhysicalRecursiveCTEKeyJoin(PhysicalPlan &physical_plan, LogicalComparisonJoin &op, PhysicalOperator &probe,
	                            PhysicalRecursiveCTEStateScan &state_scan, bool state_on_left,
	                            std::vector<idx_t> state_key_indices, std::vector<idx_t> probe_key_indices,
	                            std::vector<ExpressionType> key_comparisons,
	                            std::vector<std::unique_ptr<Expression>> probe_key_normalizers, std::vector<idx_t> left_projection_map,
	                            std::vector<idx_t> right_projection_map, idx_t estimated_cardinality);

	PhysicalRecursiveCTEStateScan &StateScan() const {
		return layout.StateScan();
	}
	const RecursiveCTEKeyJoinLayout &Layout() const {
		return layout;
	}

	std::unique_ptr<OperatorState> GetOperatorState(ExecutionContext &context) const override;
	std::string GetName() const override;
	InsertionOrderPreservingMap<std::string> ParamsToString() const override;

protected:
	OperatorResultType ExecuteInternal(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
	                                   GlobalOperatorState &gstate, OperatorState &state) const override;

private:
	RecursiveCTEKeyJoinLayout layout;
};

} // namespace duckdb
