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

#include "iresearch/types/statistics/variant.hpp"
#include "iresearch/types/variant/builder.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/types/variant/variant.hpp"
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

using Path = std::span<const VariantPathComponent>;

VariantNode FollowPath(VariantNode node, Path path) {
  for (const auto& step : path) {
    if (step.lookup_mode == VariantChildLookupMode::BY_KEY) {
      node = node.GetField(string_t(step.key));
      continue;
    }
    if (node.IsNull() || node.IsMissing() ||
        node.GetTypeId() != VariantLogicalType::ARRAY) {
      return {};
    }
    const auto elements = node.GetArrayChildren();
    if (step.index >= elements.size()) {
      return {};
    }
    node = elements[step.index];
  }
  return node;
}

bool IsValue(const VariantNode& node) {
  return !node.IsNull() && !node.IsMissing() &&
         node.GetTypeId() != VariantLogicalType::VARIANT_NULL;
}

void SliceValues(const Vector& source,
                 const RecursiveUnifiedVectorFormat& format,
                 const SelectionVector& roots, const ValidityMask& validity,
                 idx_t count, Vector& result) {
  const UnifiedVariantVectorData variant(format);
  const auto& source_values =
    ListVector::GetChild(VariantVector::GetValues(source));
  auto selected = SelectionVector::Incremental(source_values.size());
  auto& values = VariantVector::GetValues(result);
  auto* out_values = FlatVector::GetDataMutable<list_entry_t>(values);
  for (idx_t i = 0; i < count; i++) {
    if (validity.RowIsValid(i)) {
      const auto entry = variant.GetValuesListEntry(i);
      out_values[i] = entry;
      selected.set_index(entry.offset, entry.offset + roots[i]);
    }
  }
  ListVector::GetChildMutable(values).Slice(source_values, selected,
                                            source_values.size());

  auto& keys = VariantVector::GetKeys(result);
  auto& children = VariantVector::GetChildren(result);
  auto& data = VariantVector::GetData(result);
  const auto& source_keys = VariantVector::GetKeys(source);
  const auto& source_children = VariantVector::GetChildren(source);
  const auto& source_data = VariantVector::GetData(source);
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
    const auto& key_lists = UnifiedVariantVector::GetKeys(format);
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

void ExtractTyped(const Vector& variants, Path path, idx_t count,
                  Vector& result) {
  const auto& unshredded = ShreddedVector::GetUnshreddedVector(variants);
  const Vector* node = &ShreddedVector::GetShreddedVector(variants);
  for (; !path.empty(); path = path.subspan(1)) {
    const auto& typed =
      node->GetType().id() == LogicalTypeId::STRUCT
        ? StructVector::GetEntries(*node)[VariantStats::TYPED_VALUE_INDEX]
        : *node;
    if (path[0].lookup_mode != VariantChildLookupMode::BY_KEY ||
        typed.GetType().id() != LogicalTypeId::STRUCT) {
      break;
    }
    const auto field =
      VariantUtils::FindTypedField(typed.GetType(), path[0].key);
    if (!field.IsValid()) {
      break;
    }
    node = &StructVector::GetEntries(typed)[field.GetIndex()];
  }
  if (path.empty()) {
    Vector parts(LogicalType::STRUCT({{"unshredded", unshredded.GetType()},
                                      {"shredded", node->GetType()}}),
                 count);
    auto& entries = StructVector::GetEntries(parts);
    if (node->GetType().IsNested()) {
      entries[0].Reference(unshredded);
    } else {
      ConstantVector::SetNull(entries[0], count_t(count));
    }
    entries[1].Reference(*node);
    FlatVector::SetSize(parts, count_t(count));
    result.Shred(parts, count);
    return;
  }

  const VariantIterator rows(unshredded, *node);
  SelectionVector roots(count);
  ValidityMask validity(count);
  bool has_typed = false;
  idx_t found = 0;
  for (idx_t i = 0; i < count; i++) {
    const auto value = FollowPath(rows.Root(i), path);
    if (!IsValue(value)) {
      validity.SetInvalid(i);
      continue;
    }
    found++;
    if (const auto* plain = value.GetUnshredded()) {
      roots.set_index(i, plain->ValueIndex());
    } else {
      has_typed = true;
    }
  }
  if (found == 0) {
    ConstantVector::SetNull(result, count_t(count));
    return;
  }
  if (!has_typed) {
    RecursiveUnifiedVectorFormat format;
    Vector::RecursiveToUnifiedFormat(unshredded, format);
    SliceValues(unshredded, format, roots, validity, count, result);
    return;
  }
  struct Source {
    bool Emit(idx_t row, VariantBuilder& builder) {
      const auto value = FollowPath(rows.Root(row), path);
      if (!IsValue(value)) {
        return true;
      }
      emitter.Emit(value, builder);
      return false;
    }

    const VariantIterator& rows;
    const Path path;
    VariantEmitter<VariantNode> emitter;
  } source{rows, path};
  BuildVariant(source, count, result);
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
  if (variant_vec.GetVectorType() == VectorType::SHREDDED_VECTOR) {
    ExtractTyped(variant_vec, components, count, result);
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

  const auto owned_nested_data =
    std::make_unique_for_overwrite<VariantNestedData[]>(count);
  std::span nested_data(owned_nested_data.get(), count);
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

  for (idx_t i = 0; i < count; i++) {
    if (validity.RowIsValid(i) && variant.GetTypeId(i, value_index_sel[i]) ==
                                    VariantLogicalType::VARIANT_NULL) {
      validity.SetInvalid(i);
    }
  }
  SliceValues(variant_vec, source_format, value_index_sel, validity, count,
              result);
}

}  // namespace duckdb
