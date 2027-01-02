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

#include <memory>
#include <span>

#include "iresearch/types/variant/utils.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/shredded.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/variant.hpp"

namespace duckdb {
namespace {

bool TryShreddedExtractRecursive(
  const Vector& input, std::span<const VariantPathComponent> components,
  Vector& result, idx_t count, idx_t path_index = 0) {
  if (path_index >= components.size()) {
    // reached the end of the path - shred
    if (input.GetType().IsNested()) {
      // we only support this for non-nested types for now
      return false;
    }
    // create the shredded vector with an empty unshredded part
    auto shredded_type = VariantUtils::ShreddedType(input.GetType());
    Vector shredded_vector(shredded_type, count);
    auto& top_shredded = StructVector::GetEntries(shredded_vector);
    // NULL out everything in the unshredded part
    ConstantVector::SetNull(top_shredded[0], count_t(count));
    auto& shredded_child = top_shredded[1];
    shredded_child.Reference(input);

    FlatVector::SetSize(shredded_vector, count_t(count));
    result.Shred(shredded_vector, count);
    return true;
  }
  auto& component = components[path_index];
  if (component.lookup_mode != VariantChildLookupMode::BY_KEY) {
    // only by key supported
    return false;
  }
  if (input.GetType().id() != LogicalTypeId::STRUCT) {
    //! Not shredded on OBJECT, can't extract a key
    return false;
  }
  // first entry is "typed_value"
  auto& typed_entries = StructVector::GetEntries(input);
  if (typed_entries.empty()) {
    // An empty shredded STRUCT has no typed_value child.
    return false;
  }
  auto& typed_value = typed_entries[0];
  if (typed_value.GetType().id() != LogicalTypeId::STRUCT) {
    // A shredded wrapper can also contain a primitive or an array.
    return false;
  }

  const auto field =
    VariantUtils::FindTypedField(typed_value.GetType(), component.key);
  if (!field.IsValid()) {
    // key not found - bail (FIXME: could we emit constant NULL here?)
    return false;
  }
  // key found - move onto next component
  return TryShreddedExtractRecursive(
    StructVector::GetEntries(typed_value)[field.GetIndex()], components, result,
    count, path_index + 1);
}

bool TryFromShreddedExtract(const Vector& variant_vec,
                            std::span<const VariantPathComponent> components,
                            Vector& result, idx_t count) {
  if (variant_vec.GetVectorType() != VectorType::SHREDDED_VECTOR) {
    // input vector is not shredded
    return false;
  }
  if (!ShreddedVector::IsFullyShredded(variant_vec)) {
    // input vector is not fully shredded
    return false;
  }
  auto& shredded_vec = ShreddedVector::GetShreddedVector(variant_vec);
  return TryShreddedExtractRecursive(shredded_vec, components, result, count);
}

void CollectNestedData(const UnifiedVariantVectorData& variant,
                       VariantLogicalType expected_type,
                       const SelectionVector& values, idx_t count,
                       std::span<VariantNestedData> nested_data,
                       ValidityMask& validity) {
  for (idx_t i = 0; i < count; i++) {
    if (!validity.RowIsValid(i)) {
      continue;
    }
    const PlainVariantNode node(variant, i, values[i]);
    if (node.GetTypeId() == expected_type) {
      nested_data[i] = node.GetNestedData();
    } else {
      validity.SetInvalid(i);
    }
  }
}

}  // namespace

void VariantUtils::VariantExtract(
  const Vector& variant_vec, std::span<const VariantPathComponent> components,
  Vector& result, idx_t count) {
  if (components.empty()) {
    result.Slice(variant_vec, 0, count);
    return;
  }
  if (TryFromShreddedExtract(variant_vec, components, result, count)) {
    return;
  }

  RecursiveUnifiedVectorFormat source_format;
  Vector::RecursiveToUnifiedFormat(variant_vec, source_format);

  const UnifiedVariantVectorData variant(source_format);

  //! Extract always starts by looking at value_index 0
  SelectionVector value_index_sel(count);
  SelectionVector new_value_index_sel(count);
  ValidityMask validity(count);
  for (idx_t i = 0; i < count; i++) {
    value_index_sel[i] = 0;
    if (!variant.RowIsValid(i)) {
      validity.SetInvalid(i);
    }
  }

  irs::ScratchVector<VariantNestedData> owned_nested_data(count);
  std::span nested_data(owned_nested_data.data(), count);
  const auto& rows = *FlatVector::IncrementalSelectionVector();

  //! Perform the extract
  for (const auto& component : components) {
    CollectNestedData(variant,
                      component.lookup_mode == VariantChildLookupMode::BY_INDEX
                        ? VariantLogicalType::ARRAY
                        : VariantLogicalType::OBJECT,
                      value_index_sel, count, nested_data, validity);
    //! Look up the value_index of the child we're extracting
    ValidityMask found(count);
    VariantUtils::FindChildValues(variant, component, rows, count, nested_data,
                                  validity, new_value_index_sel, found);
    //! No child could be extracted, set to NULL
    validity.Combine(found, count);
    std::swap(value_index_sel, new_value_index_sel);
  }

  const auto& source_values =
    ListVector::GetChild(VariantVector::GetValues(variant_vec));
  auto selected = SelectionVector::Incremental(source_values.size());
  auto& values = VariantVector::GetValues(result);
  auto* out_values = FlatVector::GetDataMutable<list_entry_t>(values);
  for (idx_t i = 0; i < count; i++) {
    if (!validity.RowIsValid(i)) {
      continue;
    }
    const auto index = value_index_sel[i];
    if (variant.GetTypeId(i, index) == VariantLogicalType::VARIANT_NULL) {
      validity.SetInvalid(i);
      continue;
    }
    const auto entry = variant.GetValuesListEntry(i);
    out_values[i] = entry;
    selected.set_index(entry.offset, entry.offset + index);
  }
  ListVector::GetChildMutable(values).Slice(source_values, selected,
                                            source_values.size());

  auto& keys = VariantVector::GetKeys(result);
  auto& children = VariantVector::GetChildren(result);
  auto& data = VariantVector::GetData(result);
  const auto& source_keys = VariantVector::GetKeys(variant_vec);
  const auto& source_children = VariantVector::GetChildren(variant_vec);
  const auto& source_data = VariantVector::GetData(variant_vec);
  if (validity.CannotHaveNull()) {
    keys.Reference(source_keys);
    children.Reference(source_children);
    data.Reference(source_data);
  } else {
    FlatVector::SetValidity(result, validity);
    for (auto& field : StructVector::GetEntries(result)) {
      FlatVector::SetValidity(field, validity);
    }
    ListVector::GetChildMutable(keys).Reference(
      ListVector::GetChild(source_keys));
    ListVector::GetChildMutable(children).Reference(
      ListVector::GetChild(source_children));
    data.AddHeapReference(source_data);
    const auto& key_lists = UnifiedVariantVector::GetKeys(source_format);
    const auto* key_entries = key_lists.GetData<list_entry_t>();
    auto* out_keys = FlatVector::GetDataMutable<list_entry_t>(keys);
    auto* out_children = FlatVector::GetDataMutable<list_entry_t>(children);
    auto* out_data = FlatVector::GetDataMutable<string_t>(data);
    for (idx_t i = 0; i < count; i++) {
      if (validity.RowIsValidUnsafe(i)) {
        out_keys[i] = key_entries[key_lists.sel->get_index(i)];
        out_children[i] = variant.GetChildrenListEntry(i);
        out_data[i] = variant.GetData(i);
      }
    }
  }
  FlatVector::SetSize(result, count);
}

}  // namespace duckdb
