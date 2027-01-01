////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/types/variant/utils.hpp"

#include <limits>

#include "iresearch/types/decimal.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/types/variant/builder.hpp"
#include "iresearch/types/variant/shredding.hpp"
#include "iresearch/types/variant/type_axis.hpp"
#include "iresearch/types/variant/value_convert.hpp"
#include "iresearch/types/variant/visitor.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/variant.hpp"

namespace duckdb {

void VariantUtils::ThrowRowTooLarge() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                  ERR_MSG("Cannot convert value to VARIANT: encoded row size "
                          "exceeds the maximum supported ",
                          std::numeric_limits<uint32_t>::max(), " bytes"));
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
  const VariantPathComponent& component, const SelectionVector& rows,
  idx_t count, std::span<const VariantNestedData> nested_data,
  const ValidityMask& validity, SelectionVector& result, ValidityMask& found) {
  const auto find = [&](auto&& child_of) {
    for (idx_t i = 0; i < count; i++) {
      if (!validity.RowIsValid(i)) {
        continue;
      }
      const auto row = rows.get_index(i);
      const auto& nested = nested_data[i];
      const uint32_t child = child_of(row, nested);
      if (child >= nested.child_count) {
        found.SetInvalid(i);
        continue;
      }
      result[i] = variant.GetValuesIndex(row, nested.children_idx + child);
    }
  };
  if (component.lookup_mode == VariantChildLookupMode::BY_INDEX) {
    find([&](idx_t, const VariantNestedData&) { return component.index; });
    return;
  }
  const string_t key(component.key);
  uint32_t child = 0;
  find([&](idx_t row, const VariantNestedData& nested) {
    const auto has_key = [&] {
      return variant.GetKey(row, variant.GetKeysIndex(
                                   row, nested.children_idx + child)) == key;
    };
    if (child < nested.child_count && has_key()) {
      return child;
    }
    for (child = 0; child < nested.child_count && !has_key();) {
      ++child;
    }
    return child;
  });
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

  std::vector<uint32_t> unsorted_to_sorted(dictionary.size());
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
  return VariantTypes::Has(type.id()) && !type.IsNested() &&
         !type.IsJSONType() && type.id() != LogicalTypeId::BIGNUM;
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
