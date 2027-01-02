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

optional_idx VariantUtils::FindTypedField(const LogicalType& object,
                                          std::string_view key) {
  const auto& fields = StructType::GetChildTypes(object);
  for (idx_t i = 0; i < fields.size(); i++) {
    if (fields[i].first.GetIdentifierName() == key) {
      return i;
    }
  }
  return {};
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
    const PlainVariantNode object(variant, row, 0);
    if (child >= nested.child_count ||
        object.GetChildKey(nested.children_idx + child) != key) {
      child = object.FindChild(nested, key);
    }
    return child;
  });
}

Value VariantUtils::ConvertVariantToValue(PlainVariantNode variant) {
  return VariantVisitor<ValueConverter>::Visit(variant, 0);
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
// The single-pass build machinery (VariantBuilder / VariantEmitter /
// BuildVariant) lives in builder.hpp so it can be shared with the
// parquet reader. A "source" just implements 'bool Emit(idx_t row,
// VariantBuilder &builder)' (returning whether the row is a SQL NULL).
namespace {

struct VariantIteratorSource : VariantRowSizes {
  explicit VariantIteratorSource(const VariantIterator& state) : state(state) {}

  VariantSize SizeOf(idx_t row) const final {
    const auto root = state.Root(row);
    const auto* plain = root.GetUnshredded();
    return plain ? VariantSize{plain->BlobSize(), plain->ChildrenOfRow()}
                 : VariantSize{};
  }
  bool Emit(idx_t row, VariantBuilder& builder) {
    auto root = state.Root(row);
    //! Root() resolves a missing/absent root to a SQL NULL
    if (root.IsNull()) {
      return true;
    }
    emitter.Emit(root, builder);
    return false;
  }

  const VariantIterator& state;
  VariantEmitter<VariantNode> emitter;
};

}  // namespace

void VariantUtils::ToVariant(const VariantIterator& state, idx_t count,
                             Vector& result) {
  VariantIteratorSource source(state);
  BuildVariant(source, count, result, &source);
}

}  // namespace duckdb
