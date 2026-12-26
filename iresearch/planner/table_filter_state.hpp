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

#include <memory>

#include "iresearch/common/enums/filter_reorder.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/planner/table_filter.hpp"

namespace duckdb {

struct SelectionVector;
class Vector;
class ZonemapChecker;
struct TableFilterState;

struct TableFilterCacheIdentity {
  bool valid = true;
};

class TableFilterCache {
 public:
  virtual ~TableFilterCache() = default;

  void BindTo(std::shared_ptr<const TableFilterCacheIdentity> identity_p) {
    identity = std::move(identity_p);
  }
  bool IsValidFor(const TableFilterState& state) const;
  bool CanSkipAll() const {
    return (!identity || identity->valid) && MatchesNothing();
  }
  //! Whether this batch can be filtered without reading value indices. Does not
  //! advance adaptive feedback.
  virtual bool CanAcceptAll() const = 0;
  virtual void Filter(const SelectionVector& value_indices,
                      SelectionVector& sel, idx_t& count) = 0;

 private:
  virtual bool MatchesNothing() const { return false; }

  std::shared_ptr<const TableFilterCacheIdentity> identity;
};

struct ExpressionFilterExecutor {
  virtual ~ExpressionFilterExecutor() = default;

  static std::unique_ptr<ExpressionFilterExecutor> TryCreate(
    const Expression& expression, FilterReorder reorder);

  virtual idx_t FilterSelection(SelectionVector& sel, Vector& vector,
                                idx_t scan_count,
                                idx_t& approved_tuple_count) = 0;
  virtual bool HasChanged() const { return false; }
  virtual bool FiltersMasks() const { return false; }
  virtual void FilterMask(Vector& vector, idx_t count, uint64_t* mask);

  virtual bool FiltersValues() const { return false; }
  virtual bool FilterValue(const_data_ptr_t value, bool valid);
  virtual bool CanCache() const { return false; }
  virtual std::unique_ptr<TableFilterCache> CreateCache(Vector& values,
                                                        idx_t count);
};

//! Thread-local state for executing a table filter
struct TableFilterState {
 public:
  TableFilterState() = default;
  TableFilterState(const TableFilterState&) = delete;
  TableFilterState& operator=(const TableFilterState&) = delete;
  virtual ~TableFilterState();

 public:
  static std::unique_ptr<TableFilterState> Initialize(
    ClientContext& context, const TableFilter& filter);
  std::unique_ptr<TableFilterCache> CreateCache(Vector& values, idx_t count);

  //! Whether evaluating the filter can throw. Such a filter must only ever be
  //! evaluated on the rows that are still selected - evaluating it on the
  //! distinct values of a segment (a dictionary, the RLE runs) would raise
  //! errors for rows that another filter already removed
  bool can_throw = false;
  //! Whether a pure cache plan is available for this filter.
  bool can_cache = false;
  std::shared_ptr<TableFilterCacheIdentity> cache_identity;

 public:
  template<typename TARGET>
  TARGET& Cast() {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<TARGET&>(*this);
  }
  template<typename TARGET>
  const TARGET& Cast() const {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<const TARGET&>(*this);
  }
};

struct ExpressionFilterState : public TableFilterState {
 public:
  ExpressionFilterState(ClientContext& context, const Expression& expression);
  ~ExpressionFilterState() override;

  ClientContext& GetContext() {
    D_ASSERT(executor);
    return executor->GetContext();
  }

  std::unique_ptr<ExpressionExecutor> executor;
  std::unique_ptr<ExpressionFilterExecutor> fast_executor;
  //! The expression's statistics check compiled once with the state: every
  //! scan-time CheckStatistics probe routes through it instead of re-walking
  //! the expression
  std::unique_ptr<ZonemapChecker> zonemap_checker;
  //! Scratch selections reused across FilterSelection calls: the result is
  //! repointed into the caller's selection, which is always consumed before
  //! this filter runs again.
  std::shared_ptr<SelectionData> result_scratch;
  std::shared_ptr<SelectionData> chunk_scratch;
  bool can_cache_result = false;
};

}  // namespace duckdb
