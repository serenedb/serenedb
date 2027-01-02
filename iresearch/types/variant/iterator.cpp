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

#include "iresearch/types/variant/iterator.hpp"

#include "iresearch/types/variant/type_axis.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/shredded.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb {

//! Indices into the shredded "STRUCT(typed_value, untyped_value_index)" wrapper
static constexpr idx_t TYPED_VALUE_INDEX = 0;
static constexpr idx_t UNTYPED_VALUE_INDEX = 1;

static RecursiveUnifiedVectorFormat Unify(const Vector& vec) {
  RecursiveUnifiedVectorFormat format;
  Vector::RecursiveToUnifiedFormat(vec, format);
  return format;
}

namespace {

//! Whether the value at logical position 'index' of a shredded layer is valid
//! (non-NULL)
bool ShreddedIsValid(const RecursiveUnifiedVectorFormat& node, idx_t index) {
  return node.unified.validity.RowIsValid(node.unified.sel->get_index(index));
}

}  // namespace

//===--------------------------------------------------------------------===//
// VariantIterator
//===--------------------------------------------------------------------===//
VariantIterator::VariantIterator(const Vector& variant)
  //! The unshredded ("core") source is the variant itself, or the unshredded
  //! component of a shredded vector
  : unshredded_format(
      Unify(variant.GetVectorType() == VectorType::SHREDDED_VECTOR
              ? ShreddedVector::GetUnshreddedVector(variant)
              : variant)),
    unshredded(unshredded_format) {
  if (variant.GetVectorType() != VectorType::SHREDDED_VECTOR) {
    return;
  }
  is_shredded = true;

  //! Build the (recursive) view of the shredded component. This does not
  //! reconstruct the unshredded representation (unlike flattening the
  //! SHREDDED_VECTOR itself) - it only normalizes the regular, typed vectors of
  //! the shredded tree so each layer can be navigated by index.
  auto& shredded_vec = ShreddedVector::GetShreddedVector(variant);
  Vector::RecursiveToUnifiedFormat(shredded_vec, shredded_format);
}

VariantIterator::VariantIterator(const Vector& unshredded_vec,
                                 const Vector& shredded)
  : unshredded_format(Unify(unshredded_vec)), unshredded(unshredded_format) {
  is_shredded = true;
  Vector::RecursiveToUnifiedFormat(shredded, shredded_format);
}

//===--------------------------------------------------------------------===//
// Root / row validity
//===--------------------------------------------------------------------===//
VariantNode VariantIterator::ShreddedRoot(idx_t row) const {
  //! The shredded component's top-level validity is the authoritative row
  //! validity (a SQL-NULL row has the whole shredded struct set to NULL). This
  //! must be checked separately because ResolveShredded only inspects the
  //! typed_value / untyped_value_index of a wrapper, never the wrapper's own
  //! struct validity.
  if (!ShreddedIsValid(shredded_format, row)) {
    return VariantNode();
  }
  auto root = VariantNode::ResolveShredded(PlainVariantNode(unshredded, row, 0),
                                           shredded_format, row);
  //! a root value is never "missing" - treat any such case as a SQL NULL
  if (root.IsMissing()) {
    root.kind = VariantNode::Kind::NULL_VALUE;
  }
  return root;
}

//===--------------------------------------------------------------------===//
// Shredded resolution
//===--------------------------------------------------------------------===//
VariantNode VariantNode::ResolveShredded(
  PlainVariantNode unshredded, const RecursiveUnifiedVectorFormat& node,
  idx_t index) {
  if (node.logical_type.id() != LogicalTypeId::STRUCT) {
    //! A flattened (fully-consistent) primitive - a NULL here represents a
    //! VARIANT_NULL value
    if (!ShreddedIsValid(node, index)) {
      return VariantNode();
    }
    return VariantNode(unshredded, {node, index}, false);
  }

  //! A "STRUCT(typed_value, [untyped_value_index])" wrapper
  auto& typed_value = node.children[TYPED_VALUE_INDEX];
  const bool has_overlay = node.children.size() > 1;

  if (ShreddedIsValid(typed_value, index)) {
    //! The value is (at least partially) shredded. The untyped_value_index
    //! (overlay) is only relevant for OBJECTs (to merge leftover fields) - for
    //! primitives and ARRAYs we avoid reading it entirely, which is the hot
    //! path for fully-shredded values.
    if (!has_overlay ||
        typed_value.logical_type.id() != LogicalTypeId::STRUCT) {
      return VariantNode(unshredded, {typed_value, index}, false);
    }
    //! OBJECT: read the overlay - either NULL (fully shredded) or a 1-based
    //! index to the leftover object
    auto& untyped = node.children[UNTYPED_VALUE_INDEX];
    auto untyped_sel = untyped.unified.sel->get_index(index);
    uint32_t overlay = 0;
    if (untyped.unified.validity.RowIsValid(untyped_sel)) {
      overlay = untyped.unified.GetData<uint32_t>()[untyped_sel];
    }
    if (overlay == 0) {
      return VariantNode(unshredded, {typed_value, index}, false);
    }
    return VariantNode(unshredded.InSameRow(overlay - 1), {typed_value, index},
                       true);
  }

  //! The typed value is absent - the value (if any) lives entirely in the
  //! unshredded component
  if (!has_overlay) {
    //! No unshredded value -> VARIANT_NULL
    return VariantNode();
  }
  auto& untyped = node.children[UNTYPED_VALUE_INDEX];
  auto untyped_sel = untyped.unified.sel->get_index(index);
  if (!untyped.unified.validity.RowIsValid(untyped_sel)) {
    //! NULL untyped value -> VARIANT_NULL
    return VariantNode();
  }
  auto overlay_value_index = untyped.unified.GetData<uint32_t>()[untyped_sel];
  if (overlay_value_index == 0) {
    //! 0 is reserved to indicate a missing value
    return Missing();
  }
  //! The unshredded component stores 1-based value indices (0 == missing)
  return VariantNode(unshredded.InSameRow(overlay_value_index - 1));
}

bool VariantNode::IsMissing(const RecursiveUnifiedVectorFormat& node,
                            idx_t index) {
  if (node.children.size() <= UNTYPED_VALUE_INDEX ||
      ShreddedIsValid(node.children[TYPED_VALUE_INDEX], index)) {
    return false;
  }
  const auto& untyped = node.children[UNTYPED_VALUE_INDEX].unified;
  const auto position = untyped.sel->get_index(index);
  return untyped.validity.RowIsValid(position) &&
         untyped.GetData<uint32_t>()[position] == 0;
}

//===--------------------------------------------------------------------===//
// Shredded accessors
//===--------------------------------------------------------------------===//
void VariantNode::ThrowMissing() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("VariantNode::GetTypeId called on a MISSING value"));
}

VariantLogicalType ShreddedVariantNode::GetTypeId(
  this ShreddedVariantNode self) {
  auto& content = *self.layer;
  auto& type = content.logical_type;
  if (type.id() == LogicalTypeId::BOOLEAN) {
    return content.unified
               .GetData<bool>()[content.unified.sel->get_index(self.index)]
             ? VariantLogicalType::BOOL_TRUE
             : VariantLogicalType::BOOL_FALSE;
  }
  if (!VariantTypes::Has(type.id())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Shredded VARIANT type '", type.ToString(),
                            "' is not supported by VariantNode"));
  }
  return VariantTypes::FromSQL(type.id());
}

const_data_ptr_t ShreddedVariantNode::GetDataPointer(
  this ShreddedVariantNode self) {
  auto& content = *self.layer;
  auto type_size = GetTypeIdSize(content.unified.physical_type);
  return content.unified.data +
         content.unified.sel->get_index(self.index) * type_size;
}

string_t ShreddedVariantNode::GetString(this ShreddedVariantNode self) {
  auto& content = *self.layer;
  return content.unified
    .GetData<string_t>()[content.unified.sel->get_index(self.index)];
}

VariantDecimalData ShreddedVariantNode::GetDecimal(
  this ShreddedVariantNode self) {
  auto& type = self.layer->logical_type;
  return VariantDecimalData(DecimalType::GetWidth(type),
                            DecimalType::GetScale(type), self.GetDataPointer());
}

//===--------------------------------------------------------------------===//
// Nested accessors
//===--------------------------------------------------------------------===//
VariantNode VariantNode::GetField(const string_t& key) const {
  if (IsMissing() || GetTypeId() != VariantLogicalType::OBJECT) {
    return Missing();
  }
  if (kind == Kind::SHREDDED) {
    const auto& content = shredded.Layer();
    const auto position =
      VariantUtils::FindTypedField(content.logical_type, key.AsView());
    if (position.IsValid()) {
      const auto& field = content.children[position.GetIndex()];
      if (!IsMissing(field, shredded.Index())) {
        return ResolveShredded(unshredded, field, shredded.Index());
      }
    }
    if (!has_leftover) {
      return Missing();
    }
  }
  const auto nested = unshredded.GetNestedData();
  const auto child = unshredded.FindChild(nested, key);
  return child < nested.child_count
           ? VariantNode(unshredded.GetChild(nested.children_idx + child))
           : Missing();
}

//===--------------------------------------------------------------------===//
// Arrays of values of fixed width
//===--------------------------------------------------------------------===//
VariantFixedValues PlainVariantArray::GetFixedValues() const {
  if (count == 0) {
    return {};
  }
  const auto& variants = array.Variants();
  const auto first = variants.GetValueOfChild(first_child);
  const auto last = variants.GetValueOfChild(first_child + count - 1);
  const auto type_id = variants.GetTypeId(array.Row(), first);
  const auto value_size = VariantTypes::FixedSize(type_id);
  if (value_size == 0 || last - first != count - 1) {
    return {};
  }
  const auto* const type_ids = variants.GetTypeIds(array.Row(), first, count);
  if (!type_ids || memcmp(type_ids, type_ids + 1, count - 1) != 0) {
    return {};
  }
  return {.type_id = type_id,
          .value_size = value_size,
          .data = array.InSameRow(first).GetDataPointer()};
}

VariantFixedValues VariantArrayIterator::GetFixedValues() const {
  if (!element_node) {
    return PlainVariantArray(unshredded).GetFixedValues();
  }
  const auto& values = element_node->logical_type.id() == LogicalTypeId::STRUCT
                         ? element_node->children[TYPED_VALUE_INDEX]
                         : *element_node;
  const auto type_id = VariantTypes::FromSQL(values.logical_type.id());
  const auto value_size = VariantTypes::FixedSize(type_id);
  if (length == 0 || value_size == 0 || values.unified.sel->data() ||
      !values.unified.validity.CheckAllValid(base + length, base)) {
    return {};
  }
  return {.type_id = type_id,
          .value_size = value_size,
          .data = values.unified.data + base * value_size};
}

//===--------------------------------------------------------------------===//
// VariantObjectIterator
//===--------------------------------------------------------------------===//
string_t VariantObjectIterator::TypedKey(idx_t position) const {
  //! A shredded (typed) field - struct fields preserve the (logical) index of
  //! the parent
  return string_t(typed_fields[position].first.GetIdentifierName());
}

}  // namespace duckdb
