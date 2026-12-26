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

#include "iresearch/function/scalar_function.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/common/serializer/encoding_util.hpp"
#include "iresearch/common/types/variant.hpp"
#include "iresearch/common/owning_string_map.hpp"

#include <span>

namespace duckdb {
class VariantIterator;

struct VariantPathBindData : public FunctionData {
public:
	explicit VariantPathBindData();
	explicit VariantPathBindData(const std::string &input_path);
	explicit VariantPathBindData(const std::vector<std::string> &input_paths);
	VariantPathBindData(const VariantPathBindData &other) = default;

public:
	std::unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other) const override;

public:
	std::vector<std::vector<VariantPathComponent>> paths;
};

struct VariantExtractBindData : public FunctionData {
public:
	explicit VariantExtractBindData(const std::string &str);
	explicit VariantExtractBindData(uint32_t index);
	VariantExtractBindData(const VariantExtractBindData &other) = default;

public:
	std::unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other) const override;

public:
	VariantPathComponent component;
};

struct VariantNestedDataCollectionResult {
public:
	VariantNestedDataCollectionResult() : success(true) {
	}
	explicit VariantNestedDataCollectionResult(VariantLogicalType wrong_type) : success(false), wrong_type(wrong_type) {
	}

public:
	bool success;
	//! If success is false, the type that was encountered that caused the collection failure
	VariantLogicalType wrong_type;
};

struct VariantChildDataCollectionResult {
public:
	enum class Type : uint8_t { SUCCESS, INDEX_ZERO, COMPONENT_NOT_FOUND };

public:
	VariantChildDataCollectionResult() : type(Type::SUCCESS) {
	}

public:
	static VariantChildDataCollectionResult IndexZero() {
		return VariantChildDataCollectionResult(Type::INDEX_ZERO);
	}
	static VariantChildDataCollectionResult NotFound(idx_t nested_index) {
		return VariantChildDataCollectionResult(Type::COMPONENT_NOT_FOUND, nested_index);
	}

public:
	bool Success() const {
		return type == Type::SUCCESS;
	}

private:
	explicit VariantChildDataCollectionResult(Type type, idx_t index = DConstants::INVALID_INDEX)
	    : type(type), nested_data_index(index) {
	}

public:
	Type type;
	idx_t nested_data_index;
};

struct VariantPathSelection {
	explicit VariantPathSelection(const idx_t count) {
		value_index_sel.Initialize(count);
		new_value_index_sel.Initialize(count);

		// We start at values[0] for every row.
		for (idx_t i = 0; i < count; i++) {
			value_index_sel[i] = 0;
		}
	}

	SelectionVector &Input(const idx_t depth) {
		return depth % 2 == 0 ? value_index_sel : new_value_index_sel;
	}

	SelectionVector &Output(const idx_t depth) {
		return depth % 2 == 0 ? new_value_index_sel : value_index_sel;
	}

	//! Input and output buffers used during the object walk, switched per iteration
	SelectionVector value_index_sel, new_value_index_sel;
};

struct VariantUtils {
	DUCKDB_API static bool IsNestedType(const UnifiedVariantVectorData &variant, idx_t row, uint32_t value_index);
	static VariantDecimalData DecodeDecimalData(const_data_ptr_t value) {
		uint32_t width;
		value += EncodingUtil::DecodeUnsignedLEB128(value, width);
		uint32_t scale;
		value += EncodingUtil::DecodeUnsignedLEB128(value, scale);
		return VariantDecimalData(width, scale, value);
	}
	static VariantNestedData DecodeNestedData(const_data_ptr_t value) {
		VariantNestedData result;
		value += EncodingUtil::DecodeUnsignedLEB128(value, result.child_count);
		if (result.child_count) {
			EncodingUtil::DecodeUnsignedLEB128(value, result.children_idx);
		} else {
			result.children_idx = 0;
		}
		return result;
	}
	static string_t DecodeStringData(const_data_ptr_t value) {
		uint32_t length;
		value += EncodingUtil::DecodeUnsignedLEB128(value, length);
		return string_t(const_char_ptr_cast(value), length);
	}
	DUCKDB_API static VariantDecimalData DecodeDecimalData(const UnifiedVariantVectorData &variant, idx_t row,
	                                                       uint32_t value_index);
	DUCKDB_API static VariantNestedData DecodeNestedData(const UnifiedVariantVectorData &variant, idx_t row,
	                                                     uint32_t value_index);
	DUCKDB_API static string_t DecodeStringData(const UnifiedVariantVectorData &variant, idx_t row,
	                                            uint32_t value_index);
	DUCKDB_API static std::vector<std::string> GetObjectKeys(const UnifiedVariantVectorData &variant, idx_t row,
	                                               const VariantNestedData &nested_data);
	DUCKDB_API static void FindChildValues(const UnifiedVariantVectorData &variant,
	                                       const VariantPathComponent &component,
	                                       optional_ptr<const SelectionVector> sel, SelectionVector &res,
	                                       ValidityMask &res_validity, std::span<const VariantNestedData> nested_data,
	                                       const ValidityMask &validity, idx_t count);
	DUCKDB_API static VariantNestedDataCollectionResult
	CollectNestedData(const UnifiedVariantVectorData &variant, VariantLogicalType expected_type,
	                  const SelectionVector &value_index_sel, idx_t count, optional_idx row, idx_t offset,
	                  std::span<VariantNestedData> child_data, ValidityMask &validity);
	DUCKDB_API static Value ConvertVariantToValue(const UnifiedVariantVectorData &variant, idx_t row,
	                                              uint32_t values_idx);
	DUCKDB_API static void FinalizeVariantKeys(Vector &variant, OrderedOwningStringMap<uint32_t> &dictionary,
	                                           SelectionVector &sel, idx_t sel_size);
	DUCKDB_API static void VariantExtract(const Vector &input, const std::vector<VariantPathComponent> &components,
	                                      Vector &result, idx_t count);
	DUCKDB_API static void UnshredVariantData(Vector &input, Vector &output, idx_t count);
	//! Returns the type of a shredded vector that is shredded on "type"
	DUCKDB_API static LogicalType ShreddedType(const LogicalType &type);

	//! Whether or not a type is natively supported in variant
	DUCKDB_API static bool VariantSupportsType(const LogicalType &type);

	//! Build a canonical (unshredded) VARIANT vector by traversing a variant directly through a
	//! VariantIterator - avoids materializing the intermediate vector<VariantValue> tree
	DUCKDB_API static void ToVariant(const VariantIterator &state, idx_t count, Vector &result);
};

struct VariantBindUtils {
	DUCKDB_API static std::unique_ptr<FunctionData> VariantPathBind(BindScalarFunctionInput &input);
};

} // namespace duckdb
