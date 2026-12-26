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

#include "iresearch/common/enums/tuple_data_layout_enums.hpp"
#include "iresearch/common/types/validity_mask.hpp"
#include "iresearch/execution/operator/aggregate/aggregate_object.hpp"

namespace duckdb {

enum class SortKeyType : uint8_t;
struct BoundOrderByNode;

class TupleDataLayout {
 public:
  using Aggregates = std::vector<AggregateObject>;
  using ValidityBytes = TemplatedValidityMask<uint8_t>;

  //! Creates an empty TupleDataLayout
  TupleDataLayout();
  //! Create a copy of this TupleDataLayout
  TupleDataLayout Copy() const;

 public:
  //! Initializes the TupleDataLayout with the specified types and aggregates to
  //! an empty TupleDataLayout. An optional trailing region reserves
  //! owner-managed bytes at the end of every row, after the aggregate states.
  //! The region is opaque to the layout: hashing, comparison, column and
  //! aggregate offsets never reach it, and whole-row moves carry it along with
  //! the row.
  void Initialize(std::vector<LogicalType> types_p, Aggregates aggregates_p,
                  TupleDataValidityType validity_type,
                  TupleDataNestednessType nestedness_type =
                    TupleDataNestednessType::TOP_LEVEL_LAYOUT,
                  idx_t trailing_region_width = 0);
  //! Initializes the TupleDataLayout with the specified types to an empty
  //! TupleDataLayout
  void Initialize(std::vector<LogicalType> types,
                  TupleDataValidityType validity_type,
                  TupleDataNestednessType nestedness_type =
                    TupleDataNestednessType::TOP_LEVEL_LAYOUT);
  //! Initializes the TupleDataLayout with the specified aggregates to an empty
  //! TupleDataLayout
  void Initialize(Aggregates aggregates_p);
  //! Initializes a TupleDataLayout with the specified ORDER BY to an empty
  //! TupleDataLayout
  void Initialize(const std::vector<BoundOrderByNode>& orders,
                  const LogicalType& type, bool has_payload);
  static SortKeyType GetSortKeyType(const std::vector<BoundOrderByNode>& orders,
                                    const LogicalType& type, bool has_payload);
  static SortKeyType GetSortKeyType(idx_t sort_width, const LogicalType& type,
                                    bool has_payload);
  static idx_t GetSortKeyWidth(const std::vector<BoundOrderByNode>& orders);
  static idx_t GetSortKeyWidth(const std::vector<LogicalType>& types);
  static idx_t GetSortKeyWidth(const LogicalType& type);

  //! Returns the number of data columns
  inline idx_t ColumnCount() const { return types.size(); }
  //! Returns a list of the column types for this data chunk
  inline const std::vector<LogicalType>& GetTypes() const { return types; }
  //! Returns the number of aggregates
  inline idx_t AggregateCount() const { return aggregates.size(); }
  //! Returns a list of the aggregates for this data chunk
  inline Aggregates& GetAggregates() { return aggregates; }
  const inline Aggregates& GetAggregates() const { return aggregates; }
  //! Gets the sort key type of this layout (if applicable)
  inline SortKeyType GetSortKeyType() const { return sort_key_type; }
  //! Returns whether this is a sort key layout (in implementation file to avoid
  //! including here)
  bool IsSortKeyLayout() const;
  //! Returns a map from column id to the struct TupleDataLayout
  const inline TupleDataLayout& GetStructLayout(idx_t col_idx) const {
    D_ASSERT(struct_layouts->find(col_idx) != struct_layouts->end());
    return struct_layouts->find(col_idx)->second;
  }
  //! Returns the total width required for each row, including padding
  inline idx_t GetRowWidth() const { return row_width; }
  //! Returns the offset to the start of the data
  inline idx_t GetDataOffset() const { return flag_width; }
  //! Returns the total width required for the data, including padding
  inline idx_t GetDataWidth() const { return data_width; }
  //! Returns the offset to the start of the aggregates
  inline idx_t GetAggrOffset() const { return flag_width + data_width; }
  //! Returns the total width required for the aggregates, including padding
  inline idx_t GetAggrWidth() const { return aggr_width; }
  //! Returns the total width required for sorting
  inline idx_t GetSortWidth() const {
    D_ASSERT(IsSortKeyLayout());
    return sort_width;
  }
  inline const std::vector<idx_t>& GetSortSkippableBytes() const {
    D_ASSERT(IsSortKeyLayout());
    return sort_skippable_bytes;
  }
  //! Returns the column offsets into each row
  inline const std::vector<idx_t>& GetOffsets() const { return offsets; }
  //! Returns whether all columns in this layout are constant size
  inline bool AllConstant() const { return all_constant; }
  inline const std::vector<idx_t>& GetVariableColumns() const {
    return variable_columns;
  }
  //! Gets offset to where heap size is stored
  inline idx_t GetHeapSizeOffset() const { return heap_size_offset; }
  //! Returns the width of the owner-managed trailing region (0 unless requested
  //! at initialization)
  inline idx_t GetTrailingRegionWidth() const { return trailing_region_width; }
  //! Returns the offset of the owner-managed trailing region within each row
  inline idx_t GetTrailingRegionOffset() const {
    D_ASSERT(trailing_region_width > 0);
    return trailing_region_offset;
  }
  //! Returns whether any of the aggregates have a destructor
  inline bool HasDestructor() const { return !aggr_destructor_idxs.empty(); }
  //! Returns the indices of the aggregates that have destructors
  inline const std::vector<idx_t>& GetAggregateDestructorIndices() const {
    return aggr_destructor_idxs;
  }
  inline void ClearDestructorStates(const data_ptr_t row) const {
    for (const auto aggr_idx : aggr_destructor_idxs) {
      memset(row + offsets[ColumnCount() + aggr_idx], 0,
             aggregates[aggr_idx].payload_size);
    }
  }
  //! Returns whether none of the columns have NULLs
  inline bool CannotHaveNull() const {
    return validity_type == TupleDataValidityType::CANNOT_HAVE_NULL_VALUES;
  }
  inline bool CanHaveNull() const {
    return validity_type != TupleDataValidityType::CANNOT_HAVE_NULL_VALUES;
  }
  //! Returns whether any of the columns are nested (they can compare equal even
  //! if there are no explicit NULLs)
  bool HasNestedTypes() const;

 private:
  //! The types of the data columns
  std::vector<LogicalType> types;
  //! The aggregate functions
  Aggregates aggregates;
  //! The sort key type associated with orders
  SortKeyType sort_key_type;
  //! Structs are a recursive TupleDataLayout
  std::unique_ptr<irs::containers::NodeHashMap<idx_t, TupleDataLayout>>
    struct_layouts;
  //! The width of the validity header
  idx_t flag_width;
  //! The width of the data portion
  idx_t data_width;
  //! The width of the aggregate state portion
  idx_t aggr_width;
  //! The width of the sort key
  idx_t sort_width;
  //! Bytes that are skippable during sorting
  std::vector<idx_t> sort_skippable_bytes;
  //! The width of the entire row
  idx_t row_width;
  //! The width and offset of the owner-managed trailing region
  idx_t trailing_region_width;
  idx_t trailing_region_offset;
  //! The offsets to the columns and aggregate data in each row
  std::vector<idx_t> offsets;
  //! Whether all columns in this layout are constant size
  bool all_constant;
  //! Indices of the variable columns
  std::vector<idx_t> variable_columns;
  //! Offset to the heap size of every row
  idx_t heap_size_offset;
  //! Indices of aggregate functions that have a destructor
  std::vector<idx_t> aggr_destructor_idxs;
  //! Whether none of the columns have NULLs
  TupleDataValidityType validity_type;
};

}  // namespace duckdb
