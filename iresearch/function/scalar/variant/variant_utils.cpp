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

#include "iresearch/function/scalar/variant_utils.hpp"

#include "iresearch/common/type_visitor.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/types/decimal.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/types/variant/variant_builder.hpp"
#include "iresearch/common/types/variant_visitor.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/variant_vector.hpp"
#include "iresearch/function/variant/variant_shredding.hpp"
#include "iresearch/function/variant/variant_value_convert.hpp"
#include "iresearch/utils/tracked.hpp"

namespace duckdb {

PhysicalType VariantDecimalData::GetPhysicalType() const {
  if (width > DecimalWidth<int64_t>::max) {
    return PhysicalType::INT128;
  } else if (width > DecimalWidth<int32_t>::max) {
    return PhysicalType::INT64;
  } else if (width > DecimalWidth<int16_t>::max) {
    return PhysicalType::INT32;
  } else {
    return PhysicalType::INT16;
  }
}

bool VariantUtils::IsNestedType(const UnifiedVariantVectorData& variant,
                                idx_t row, uint32_t value_index) {
  auto type_id = variant.GetTypeId(row, value_index);
  return type_id == VariantLogicalType::ARRAY ||
         type_id == VariantLogicalType::OBJECT;
}

static const_data_ptr_t GetValueData(const UnifiedVariantVectorData& variant,
                                     idx_t row, uint32_t value_index) {
  return const_data_ptr_cast(variant.GetData(row).GetData()) +
         variant.GetByteOffset(row, value_index);
}

VariantDecimalData VariantUtils::DecodeDecimalData(
  const UnifiedVariantVectorData& variant, idx_t row, uint32_t value_index) {
  D_ASSERT(variant.GetTypeId(row, value_index) == VariantLogicalType::DECIMAL);
  return DecodeDecimalData(GetValueData(variant, row, value_index));
}

string_t VariantUtils::DecodeStringData(const UnifiedVariantVectorData& variant,
                                        idx_t row, uint32_t value_index) {
  return DecodeStringData(GetValueData(variant, row, value_index));
}

VariantNestedData VariantUtils::DecodeNestedData(
  const UnifiedVariantVectorData& variant, idx_t row, uint32_t value_index) {
  D_ASSERT(IsNestedType(variant, row, value_index));
  return DecodeNestedData(GetValueData(variant, row, value_index));
}

std::vector<std::string> VariantUtils::GetObjectKeys(
  const UnifiedVariantVectorData& variant, idx_t row,
  const VariantNestedData& nested_data) {
  std::vector<std::string> object_keys;
  for (idx_t child_idx = 0; child_idx < nested_data.child_count; child_idx++) {
    auto child_key_id =
      variant.GetKeysIndex(row, nested_data.children_idx + child_idx);
    object_keys.push_back(variant.GetKey(row, child_key_id).GetString());
  }
  return object_keys;
}

void VariantUtils::FindChildValues(
  const UnifiedVariantVectorData& variant,
  const VariantPathComponent& component,
  optional_ptr<const SelectionVector> sel, SelectionVector& res,
  ValidityMask& res_validity, std::span<const VariantNestedData> nested_data,
  const ValidityMask& validity, idx_t count) {
  for (idx_t i = 0; i < count; i++) {
    auto row_index = sel ? sel->get_index(i) : i;

    if (!validity.RowIsValid(i)) {
      continue;
    }
    auto& nested_data_entry = nested_data[i];
    if (component.lookup_mode == VariantChildLookupMode::BY_INDEX) {
      auto child_idx = component.index;
      if (child_idx >= nested_data_entry.child_count) {
        //! The list is too small to contain this index
        res_validity.SetInvalid(i);
        continue;
      }
      auto value_id = variant.GetValuesIndex(
        row_index, nested_data_entry.children_idx + child_idx);
      res[i] = value_id;
      continue;
    }
    bool found_child = false;
    for (idx_t child_idx = 0; child_idx < nested_data_entry.child_count;
         child_idx++) {
      auto value_id = variant.GetValuesIndex(
        row_index, nested_data_entry.children_idx + child_idx);
      auto key_id = variant.GetKeysIndex(
        row_index, nested_data_entry.children_idx + child_idx);

      auto& child_key = variant.GetKey(row_index, key_id);
      if (child_key == component.key) {
        //! Found the key we're looking for
        res[i] = value_id;
        found_child = true;
        break;
      }
    }
    if (!found_child) {
      res_validity.SetInvalid(i);
    }
  }
}

VariantNestedDataCollectionResult VariantUtils::CollectNestedData(
  const UnifiedVariantVectorData& variant, VariantLogicalType expected_type,
  const SelectionVector& value_index_sel, idx_t count, optional_idx row,
  idx_t offset, std::span<VariantNestedData> child_data,
  ValidityMask& validity) {
  VariantLogicalType wrong_type = VariantLogicalType::VARIANT_NULL;
  for (idx_t i = 0; i < count; i++) {
    auto row_index = row.IsValid() ? row.GetIndex() : i;

    //! NOTE: the validity is assumed to be from a FlatVector
    //! Is the input row NULL ?
    if (!variant.RowIsValid(row_index) || !validity.RowIsValid(i)) {
      validity.SetInvalid(i);
      continue;
    }

    //! Is the variant value NULL ?
    auto type_id = variant.GetTypeId(row_index, value_index_sel[i]);
    if (type_id == VariantLogicalType::VARIANT_NULL) {
      validity.SetInvalid(i);
      continue;
    }

    //! Is the type of the VARIANT correct?
    if (type_id != expected_type) {
      if (wrong_type == VariantLogicalType::VARIANT_NULL) {
        //! Record the type of the first row that doesn't have the expected type
        wrong_type = type_id;
      }
      validity.SetInvalid(i);
      continue;
    }

    child_data[i] = DecodeNestedData(variant, row_index, value_index_sel[i]);
  }

  if (wrong_type != VariantLogicalType::VARIANT_NULL) {
    return VariantNestedDataCollectionResult(wrong_type);
  }
  return VariantNestedDataCollectionResult();
}

Value VariantUtils::ConvertVariantToValue(
  const UnifiedVariantVectorData& variant, idx_t row, uint32_t values_idx) {
  return VariantVisitor<ValueConverter>::Visit(variant, row, values_idx, 0);
}

void VariantUtils::FinalizeVariantKeys(
  Vector& variant, OrderedOwningStringMap<uint32_t>& dictionary,
  SelectionVector& sel, idx_t sel_size) {
  auto& keys = VariantVector::GetKeys(variant);
  auto& keys_entry = ListVector::GetChildMutable(keys);
  auto keys_entry_data = FlatVector::GetDataMutable<string_t>(keys_entry);

  bool already_sorted = true;

  irs::TrackedVector<uint32_t> unsorted_to_sorted(dictionary.size());
  auto it = dictionary.begin();
  for (uint32_t sorted_idx = 0; sorted_idx < dictionary.size(); sorted_idx++) {
    auto unsorted_idx = it->second;
    if (unsorted_idx != sorted_idx) {
      already_sorted = false;
    }
    unsorted_to_sorted[unsorted_idx] = sorted_idx;
    D_ASSERT(sorted_idx < ListVector::GetListSize(keys));
    keys_entry_data[sorted_idx] = it->first;
    auto size = static_cast<uint32_t>(keys_entry_data[sorted_idx].GetSize());
    keys_entry_data[sorted_idx].SetSizeAndFinalize(size, size);
    it++;
  }

  //! The caller slices this vector into a dictionary that still spans every key
  //! slot, but only the distinct keys are written above - zero the remaining
  //! slots so they hold empty strings instead of uninitialized memory
  auto keys_entry_size = ListVector::GetListSize(keys);
  if (dictionary.size() < keys_entry_size) {
    memset(keys_entry_data + dictionary.size(), 0,
           sizeof(string_t) * (keys_entry_size - dictionary.size()));
  }

  if (!already_sorted) {
    //! Adjust the selection vector to point to the right dictionary index
    for (idx_t i = 0; i < sel_size; i++) {
      auto& entry = sel[i];
      auto sorted_idx = unsorted_to_sorted[entry];
      entry = sorted_idx;
    }
  }
}

LogicalType VariantUtils::ShreddedType(const LogicalType& logical_type) {
  auto shredding_type =
    TypeVisitor::VisitReplace(logical_type, [](const LogicalType& type) {
      if (type.id() == LogicalTypeId::STRUCT) {
        return LogicalType::STRUCT({{"typed_value", type}});
      }
      return type;
    });
  return LogicalType::STRUCT(
    {{"unshredded", VariantShredding::GetUnshreddedType()},
     {"shredded", shredding_type}});
}

bool VariantUtils::VariantSupportsType(const LogicalType& type) {
  if (type.IsJSONType()) {
    return false;
  }
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
    case LogicalTypeId::VARCHAR:
    case LogicalTypeId::BLOB:
    case LogicalTypeId::UUID:
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_NS:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIME_TZ:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
    case LogicalTypeId::INTERVAL:
    case LogicalTypeId::BIT:
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::DECIMAL:
      return true;
    default:
      return false;
  }
}

//===--------------------------------------------------------------------===//
// ToVariant sources
//===--------------------------------------------------------------------===//
// The single-pass build machinery (VariantBuilder / EmitIterator /
// BuildVariant) lives in variant_builder.hpp so it can be shared with the
// parquet reader. A "source" just implements 'bool Emit(idx_t row,
// VariantBuilder &builder)' (returning whether the row is a SQL NULL).
namespace {

struct VariantIteratorSource {
  explicit VariantIteratorSource(const VariantIterator& state) : state(state) {}
  bool Emit(idx_t row, VariantBuilder& builder) const {
    auto root = state.Root(row);
    //! Root() resolves a missing/absent root to a SQL NULL
    if (root.IsNull()) {
      return true;
    }
    EmitIterator(root, builder);
    return false;
  }

  const VariantIterator& state;
};

}  // namespace

void VariantUtils::ToVariant(const VariantIterator& state, idx_t count,
                             Vector& result) {
  VariantIteratorSource source(state);
  BuildVariant(source, count, result);
}

}  // namespace duckdb
