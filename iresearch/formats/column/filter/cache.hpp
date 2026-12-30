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

#include <memory>
#include <utility>

#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/selection.hpp"

namespace duckdb {

struct TableFilterCacheIdentity {
  bool valid = true;
};

class TableFilterCache {
 public:
  virtual ~TableFilterCache() = default;

  void BindTo(std::shared_ptr<const TableFilterCacheIdentity> identity_p) {
    identity = std::move(identity_p);
  }
  bool IsValidFor(
    const std::shared_ptr<TableFilterCacheIdentity>& current) const {
    return identity && identity->valid && identity == current;
  }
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

}  // namespace duckdb
