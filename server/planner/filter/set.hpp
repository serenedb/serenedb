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

#pragma once

#include <absl/synchronization/mutex.h>

#include <map>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/containers/reference_map.hpp"
#include "server/planner/filter/table_filter.hpp"

namespace duckdb {

class PhysicalOperator;
class PhysicalTableScan;

class TableFilterSet {
 public:
  void PushFilter(ProjectionIndex col_idx, std::unique_ptr<TableFilter> filter);
  void PushMultiColumnFilter(std::unique_ptr<TableFilter> filter);
  void RemoveRepeatedConjuncts();
  bool HasFilters() const { return !filters.empty(); }
  idx_t FilterCount() const { return filters.size(); }
  bool HasMultiColumnFilters() const { return !multi_column_filters.empty(); }
  //! Whether a barrier can join the filters of the column. All filters of a
  //! column run together, so of any two columns one has to be able to run
  //! completely before the other
  bool TakesBarrier(ProjectionIndex col_idx, idx_t level) const;
  bool HasFilter(ProjectionIndex col_idx) const {
    return filters.contains(col_idx);
  }
  TableFilter& GetFilterByColumnIndexMutable(ProjectionIndex col_idx);
  optional_ptr<TableFilter> TryGetFilterByColumnIndexMutable(
    ProjectionIndex col_idx);
  const TableFilter& GetFilterByColumnIndex(ProjectionIndex col_idx) const;
  optional_ptr<const TableFilter> TryGetFilterByColumnIndex(
    ProjectionIndex col_idx) const;
  void SetFilterByColumnIndex(ProjectionIndex col_idx,
                              std::unique_ptr<TableFilter> filter) {
    filters[col_idx] = std::move(filter);
  }
  void RemoveFilterByColumnIndex(ProjectionIndex col_idx) {
    filters.erase(col_idx);
  }
  void ClearFilters();
  const std::vector<std::unique_ptr<TableFilter>>& GetMultiColumnFilters()
    const {
    return multi_column_filters;
  }

  std::unique_ptr<TableFilterSet> Copy() const;

  void Serialize(Serializer& serializer) const;

 public:
  class TableFilterIteratorEntry {
   public:
    explicit TableFilterIteratorEntry(
      std::map<ProjectionIndex, std::unique_ptr<TableFilter>>::iterator it)
      : iterator(it) {}

    ProjectionIndex GetIndex() const { return iterator->first; }
    TableFilter& Filter() { return *iterator->second; }
    const TableFilter& Filter() const { return *iterator->second; }
    std::unique_ptr<TableFilter> TakeFilter() {
      return std::move(iterator->second);
    }

   public:
    std::map<ProjectionIndex, std::unique_ptr<TableFilter>>::iterator iterator;
  };

  class ConstTableFilterIteratorEntry {
   public:
    explicit ConstTableFilterIteratorEntry(
      std::map<ProjectionIndex, std::unique_ptr<TableFilter>>::const_iterator
        it)
      : iterator(it) {}

    ProjectionIndex GetIndex() const { return iterator->first; }
    const TableFilter& Filter() const { return *iterator->second; }

   public:
    std::map<ProjectionIndex, std::unique_ptr<TableFilter>>::const_iterator
      iterator;
  };

  // iterator
  template<typename T>
  class TableFilterIterator {
   public:
    explicit TableFilterIterator(T entry_p) : entry(std::move(entry_p)) {}

   public:
    TableFilterIterator& operator++() {
      ++entry.iterator;
      return *this;
    }
    bool operator==(const TableFilterIterator& other) const {
      return entry.iterator == other.entry.iterator;
    }
    T& operator*() { return entry; }
    const T& operator*() const { return entry; }

   private:
    T entry;
  };

  TableFilterIterator<TableFilterIteratorEntry>
  begin() {  // NOLINT: match stl API
    return TableFilterIterator<TableFilterIteratorEntry>(
      TableFilterIteratorEntry(filters.begin()));
  }
  TableFilterIterator<TableFilterIteratorEntry>
  end() {  // NOLINT: match stl API
    return TableFilterIterator<TableFilterIteratorEntry>(
      TableFilterIteratorEntry(filters.end()));
  }
  TableFilterIterator<ConstTableFilterIteratorEntry> begin()
    const {  // NOLINT: match stl API
    return TableFilterIterator<ConstTableFilterIteratorEntry>(
      ConstTableFilterIteratorEntry(filters.begin()));
  }
  TableFilterIterator<ConstTableFilterIteratorEntry> end()
    const {  // NOLINT: match stl API
    return TableFilterIterator<ConstTableFilterIteratorEntry>(
      ConstTableFilterIteratorEntry(filters.end()));
  }

 private:
  std::map<ProjectionIndex, std::unique_ptr<TableFilter>> filters;
  std::vector<std::unique_ptr<TableFilter>> multi_column_filters;
};

class DynamicTableFilterSet {
 public:
  void ClearFilters(const PhysicalOperator& op);
  void PushFilter(const PhysicalOperator& op, ProjectionIndex column_index,
                  std::unique_ptr<TableFilter> filter);

  std::vector<std::shared_ptr<DynamicTableFilterSet>> AddDisjunction(
    ProjectionIndex column, idx_t alternative_count);
  std::vector<std::reference_wrapper<DynamicTableFilterSet>>
  GetDisjunctionFilters() const;

  bool HasFilters() const;
  std::unique_ptr<TableFilterSet> GetFinalTableFilters(
    const PhysicalTableScan& scan,
    optional_ptr<TableFilterSet> existing_filters) const;

 private:
  std::unique_ptr<Expression> CopyColumnFilter(ProjectionIndex column) const;

  struct FilterDisjunction {
    ProjectionIndex column;
    std::vector<std::shared_ptr<DynamicTableFilterSet>> alternatives;
  };

  mutable absl::Mutex lock;
  reference_map_t<const PhysicalOperator, std::unique_ptr<TableFilterSet>>
    filters;
  std::vector<FilterDisjunction> disjunctions;
};

}  // namespace duckdb
