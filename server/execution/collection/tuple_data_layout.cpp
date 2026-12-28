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

#include "server/execution/collection/tuple_data_layout.hpp"

#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

TupleDataLayout::TupleDataLayout()
  : all_constant(true),
    validity_type(TupleDataValidityType::CAN_HAVE_NULL_VALUES),
    flag_width(0),
    data_width(0),
    aggr_width(0),
    row_width(0),
    trailing_region_width(0),
    trailing_region_offset(0),
    heap_size_offset(0) {}

TupleDataLayout TupleDataLayout::Copy() const {
  TupleDataLayout result;
  result.types = this->types;
  result.aggregates = this->aggregates;
  if (this->struct_layouts) {
    result.struct_layouts =
      std::make_unique<irs::containers::FlatHashMap<idx_t, TupleDataLayout>>();
    for (const auto& entry : *this->struct_layouts) {
      result.struct_layouts->emplace(entry.first, entry.second.Copy());
    }
  }
  result.flag_width = this->flag_width;
  result.data_width = this->data_width;
  result.aggr_width = this->aggr_width;
  result.row_width = this->row_width;
  result.trailing_region_width = this->trailing_region_width;
  result.trailing_region_offset = this->trailing_region_offset;
  result.offsets = this->offsets;
  result.all_constant = this->all_constant;
  result.heap_size_offset = this->heap_size_offset;
  result.aggr_destructor_idxs = this->aggr_destructor_idxs;
  result.validity_type = this->validity_type;
  return result;
}

void TupleDataLayout::Initialize(std::vector<LogicalType> types_p,
                                 Aggregates aggregates_p,
                                 TupleDataValidityType validity_type_p,
                                 TupleDataNestednessType nestedness_type,
                                 idx_t trailing_region_width_p) {
  offsets.clear();
  aggr_destructor_idxs.clear();
  types = std::move(types_p);
  all_constant = true;
  variable_columns.clear();

  // Null mask at the front - 1 bit per value.
  validity_type = validity_type_p;
  flag_width =
    ValidityBytes::ValidityMaskSize(CannotHaveNull() ? 0 : types.size());
  row_width = flag_width;

  // Whether all columns are constant size.
  for (idx_t col_idx = 0; col_idx < types.size(); col_idx++) {
    const auto& type = types[col_idx];
    if (type.InternalType() == PhysicalType::STRUCT) {
      // structs are recursively stored as a TupleDataLayout again
      const auto& child_types = StructType::GetChildTypes(type);
      std::vector<LogicalType> child_type_vector;
      child_type_vector.reserve(child_types.size());
      for (auto& ct : child_types) {
        child_type_vector.emplace_back(ct.second);
      }
      if (!struct_layouts) {
        struct_layouts = std::make_unique<
          irs::containers::FlatHashMap<idx_t, TupleDataLayout>>();
      }
      auto struct_entry = struct_layouts->emplace(col_idx, TupleDataLayout());
      struct_entry.first->second.Initialize(
        std::move(child_type_vector),
        TupleDataValidityType::CAN_HAVE_NULL_VALUES,
        TupleDataNestednessType::NESTED_STRUCT_LAYOUT);

      if (!struct_entry.first->second.AllConstant()) {
        all_constant = false;
        variable_columns.push_back(col_idx);
      }
    } else if (!TypeIsConstantSize(type.InternalType())) {
      all_constant = false;
      variable_columns.push_back(col_idx);
    }
  }

  // This enables pointer recomputation for out-of-core.
  if (nestedness_type == TupleDataNestednessType::TOP_LEVEL_LAYOUT &&
      !all_constant) {
    heap_size_offset = row_width;
    row_width += sizeof(idx_t);
  }

  // Data columns. No alignment required.
  for (idx_t col_idx = 0; col_idx < types.size(); col_idx++) {
    const auto& type = types[col_idx];
    offsets.push_back(row_width);
    const auto physical_type = type.InternalType();
    if (TypeIsConstantSize(physical_type) ||
        physical_type == PhysicalType::VARCHAR) {
      row_width += GetTypeIdSize(physical_type);
    } else if (physical_type == PhysicalType::STRUCT) {
      // Just get the size of the TupleDataLayout of the struct
      row_width += GetStructLayout(col_idx).GetRowWidth();
    } else {
      // Variable size types use pointers to the actual data (can be swizzled).
      // Again, we would use sizeof(data_ptr_t), but this is not guaranteed to
      // be equal to sizeof(idx_t).
      row_width += sizeof(idx_t);
    }
  }

  // Alignment padding for aggregates
  const auto align = !aggregates_p.empty();
#ifndef DUCKDB_ALLOW_UNDEFINED
  if (align) {
    row_width = AlignValue(row_width);
  }
#endif
  data_width = row_width - flag_width;

  // Aggregate fields.
  aggregates = std::move(aggregates_p);
  for (auto& aggregate : aggregates) {
    offsets.push_back(row_width);
    row_width += aggregate.payload_size;
#ifndef DUCKDB_ALLOW_UNDEFINED
    D_ASSERT(aggregate.payload_size == AlignValue(aggregate.payload_size));
#endif
  }
  aggr_width = row_width - data_width - flag_width;

  // Alignment padding for the next row
#ifndef DUCKDB_ALLOW_UNDEFINED
  if (align) {
    row_width = AlignValue(row_width);
  }
#endif

  // The owner-managed trailing region sits after the aggregate states and their
  // padding.
  trailing_region_width = AlignValue(trailing_region_width_p);
  trailing_region_offset = row_width;
  row_width += trailing_region_width;

  for (idx_t aggr_idx = 0; aggr_idx < aggregates.size(); aggr_idx++) {
    const auto& aggr = aggregates[aggr_idx];
    if (aggr.function.HasStateDestructorCallback()) {
      aggr_destructor_idxs.push_back(aggr_idx);
    }
  }
}

void TupleDataLayout::Initialize(std::vector<LogicalType> types_p,
                                 TupleDataValidityType validity_type,
                                 TupleDataNestednessType nestedness_type) {
  Initialize(std::move(types_p), Aggregates(), validity_type, nestedness_type);
}

void TupleDataLayout::Initialize(Aggregates aggregates_p) {
  Initialize(std::vector<LogicalType>(), std::move(aggregates_p),
             TupleDataValidityType::CANNOT_HAVE_NULL_VALUES,
             TupleDataNestednessType::TOP_LEVEL_LAYOUT);
}

bool TupleDataLayout::HasNestedTypes() const {
  for (const auto& type : types) {
    if (type.IsNested()) {
      return true;
    }
  }
  return false;
}

}  // namespace duckdb
