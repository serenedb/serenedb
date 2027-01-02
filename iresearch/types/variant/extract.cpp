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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <memory>
#include <numeric>
#include <span>

#include "iresearch/types/statistics/variant.hpp"
#include "iresearch/types/variant/builder.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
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

SelectionVector WithNestedValues(const UnifiedVariantVectorData& variant,
                                 const SelectionVector& roots,
                                 std::span<const uint32_t> nested,
                                 const SelectionVector& plain, idx_t size,
                                 idx_t source_size, list_entry_t* out_values) {
  SelectionVector selected(size + source_size);
  auto* out = std::copy_n(plain.data(), size, selected.data());
  std::iota(out, out + source_size, sel_t{0});
  for (const auto i : nested) {
    const auto entry = variant.GetValuesListEntry(i);
    out_values[i] = {size + entry.offset, entry.length};
    out[entry.offset] = entry.offset + roots[i];
  }

  irs::TrackedVector<sel_t> copies;
  for (const auto i : nested) {
    const auto entry = variant.GetValuesListEntry(i);
    const auto root = UnsafeNumericCast<sel_t>(entry.offset + roots[i]);
    if (out[entry.offset] == root) {
      continue;
    }
    out_values[i].offset = size + source_size + copies.size();
    irs::containers::ReserveMore(copies, entry.length);
    copies.push_back(root);
    for (idx_t j = 1; j < entry.length; j++) {
      copies.push_back(entry.offset + j);
    }
  }
  if (copies.empty()) {
    return selected;
  }
  SelectionVector all(size + source_size + copies.size());
  absl::c_copy(copies,
               std::copy_n(selected.data(), size + source_size, all.data()));
  return all;
}

void SliceValues(const Vector& source,
                 const RecursiveUnifiedVectorFormat& format,
                 const SelectionVector& roots, ValidityMask& validity,
                 idx_t count, Vector& result) {
  const UnifiedVariantVectorData variant(format);
  const auto& source_values =
    ListVector::GetChild(VariantVector::GetValues(source));
  auto& values = VariantVector::GetValues(result);
  auto* out_values = FlatVector::GetDataMutable<list_entry_t>(values);
  SelectionVector selected(count);
  irs::TrackedVector<uint32_t> nested;
  idx_t size = 0;
  for (idx_t i = 0; i < count; i++) {
    if (!validity.RowIsValid(i)) {
      continue;
    }
    switch (variant.GetTypeId(i, roots[i])) {
      case VariantLogicalType::VARIANT_NULL:
        validity.SetInvalid(i);
        break;
      case VariantLogicalType::OBJECT:
      case VariantLogicalType::ARRAY:
        if (nested.empty()) {
          nested.reserve(count);
        }
        nested.push_back(i);
        break;
      default:
        selected.set_index(size,
                           variant.GetValuesListEntry(i).offset + roots[i]);
        out_values[i] = {size++, 1};
        break;
    }
  }
  if (!nested.empty()) {
    const auto source_size = source_values.size();
    selected = WithNestedValues(variant, roots, nested, selected, size,
                                source_size, out_values);
    size = selected.Capacity();
  }
  ListVector::GetChildMutable(values).Slice(source_values, selected, size);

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

void ReferenceTyped(const Vector& unshredded, const Vector& node, idx_t count,
                    Vector& result) {
  if (node.GetType().id() != LogicalTypeId::STRUCT) {
    result.Reference(node);
    return;
  }
  const auto& source = StructVector::GetEntries(node);
  UnifiedVectorFormat typed;
  source[VariantStats::TYPED_VALUE_INDEX].ToUnifiedFormat(typed);
  if (typed.validity.CannotHaveNull()) {
    result.Reference(node);
    return;
  }
  auto& children = StructVector::GetEntries(result);
  for (idx_t i = 0; i < source.size(); i++) {
    children[i].Reference(source[i]);
  }
  const VariantIterator rows(unshredded, node);
  ValidityMask validity(count);
  for (idx_t i = 0; i < count; i++) {
    if (!IsValue(rows.Root(i))) {
      validity.SetInvalid(i);
    }
  }
  FlatVector::SetValidity(result, validity);
  FlatVector::SetSize(result, count_t(count));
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
    ReferenceTyped(unshredded, *node, count, entries[1]);
    FlatVector::SetSize(parts, count_t(count));
    result.Shred(parts, count);
    return;
  }

  const VariantIterator rows(unshredded, *node);
  irs::TrackedVector<VariantNode> found;
  found.reserve(count);
  SelectionVector roots(count);
  ValidityMask validity(count);
  bool has_plain = false;
  bool has_typed = false;
  for (idx_t i = 0; i < count; i++) {
    const auto& value = found.emplace_back(FollowPath(rows.Root(i), path));
    if (!IsValue(value)) {
      validity.SetInvalid(i);
      continue;
    }
    if (const auto* plain = value.GetUnshredded()) {
      has_plain = true;
      roots.set_index(i, plain->ValueIndex());
    } else {
      has_typed = true;
    }
  }
  if (!has_plain && !has_typed) {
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
      if (!validity.RowIsValid(row)) {
        return true;
      }
      emitter.Emit(found[row], builder);
      return false;
    }

    const irs::TrackedVector<VariantNode>& found;
    const ValidityMask& validity;
    VariantEmitter<VariantNode> emitter;
  } source{found, validity};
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

  SliceValues(variant_vec, source_format, value_index_sel, validity, count,
              result);
}

}  // namespace duckdb
