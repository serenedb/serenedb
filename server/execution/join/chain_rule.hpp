////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/synchronization/mutex.h>

#include <atomic>
#include <optional>
#include <span>

#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/type_util.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "server/execution/collection/tuple_data_layout.hpp"

namespace duckdb {

class JoinChainRule {
 public:
  struct Rows {
    data_ptr_t first = nullptr;
    data_ptr_t second = nullptr;
  };

  static std::optional<JoinChainRule> Create(ExpressionType comparison,
                                             const TupleDataLayout& layout,
                                             idx_t column) {
    switch (layout.GetTypes()[column].InternalType()) {
      case PhysicalType::LIST:
      case PhysicalType::STRUCT:
      case PhysicalType::ARRAY:
        return std::nullopt;
      default:
        break;
    }
    switch (comparison) {
      case ExpressionType::COMPARE_LESSTHAN:
      case ExpressionType::COMPARE_LESSTHANOREQUALTO:
        return JoinChainRule(Keep::GREATEST, layout, column);
      case ExpressionType::COMPARE_GREATERTHAN:
      case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
        return JoinChainRule(Keep::SMALLEST, layout, column);
      case ExpressionType::COMPARE_NOTEQUAL:
        return JoinChainRule(Keep::TWO_DIFFERENT, layout, column);
      case ExpressionType::COMPARE_DISTINCT_FROM:
        return JoinChainRule(Keep::TWO_DISTINCT, layout, column);
      default:
        return std::nullopt;
    }
  }

  bool KeepsOneRow() const {
    return keep == Keep::GREATEST || keep == Keep::SMALLEST;
  }

  template<typename ENTRY>
  struct Target {
    std::atomic<ENTRY>& entry;
    ENTRY inserted;
    data_ptr_t row;
  };

  //! Every entry keeps the row that decides all comparisons with its chain
  template<bool PARALLEL>
  void InsertDecidingRows(const idx_t count, const idx_t pointer_offset,
                          const auto& target_of, const auto& row_of) const {
    D_ASSERT(KeepsOneRow());
    VisitPhysicalType<true>(type, [&]<typename T>() {
      irs::Resolve(keep == Keep::GREATEST, [&]<bool GREATEST> {
        irs::Resolve(can_have_null, [&]<bool HAS_NULL> {
          for (idx_t i = 0; i < count; i++) {
            InsertDecidingRow<PARALLEL, T, GREATEST, HAS_NULL>(
              target_of(i), pointer_offset, row_of);
          }
        });
      });
    });
  }

  template<typename NEXT>
  Rows FindDeciding(const data_ptr_t row, NEXT&& next) const {
    return VisitPhysicalType<true>(
      type, [&]<typename T>() { return FindDeciding<T>(row, next); });
  }

 private:
  enum class Keep : uint8_t {
    GREATEST,
    SMALLEST,
    TWO_DIFFERENT,
    TWO_DISTINCT,
  };

  JoinChainRule(Keep keep, const TupleDataLayout& layout, idx_t column)
    : column_count(layout.ColumnCount()),
      column(column),
      value_offset(layout.GetOffsets()[column]),
      type(layout.GetTypes()[column].InternalType()),
      keep(keep),
      can_have_null(layout.CanHaveNull()) {}

  bool IsValid(const data_ptr_t row) const {
    return !can_have_null || TupleDataLayout::ValidityBytes(row, column_count)
                               .RowIsValidUnsafe(column);
  }

  template<bool PARALLEL, typename T, bool GREATEST, bool HAS_NULL,
           typename ENTRY>
  IRS_FORCE_INLINE void InsertDecidingRow(const Target<ENTRY> target,
                                          const idx_t pointer_offset,
                                          const auto& row_of) const {
    const auto decides = [&](const ENTRY head) IRS_FORCE_INLINE {
      const data_ptr_t kept = row_of(head);
      return !kept | IsAhead<T, GREATEST, HAS_NULL>(target.row,
                                                    kept ? kept : target.row);
    };
    Store<uint64_t>(0, target.row + pointer_offset);
    if constexpr (PARALLEL) {
      auto head = target.entry.load(std::memory_order_acquire);
      while (decides(head) &&
             !target.entry.compare_exchange_weak(head, target.inserted,
                                                 std::memory_order_acq_rel,
                                                 std::memory_order_acquire)) {
      }
    } else {
      const auto head = target.entry.load(std::memory_order_relaxed);
      target.entry.store(decides(head) ? target.inserted : head,
                         std::memory_order_relaxed);
    }
  }

  template<typename T, bool GREATEST, bool HAS_NULL>
  IRS_FORCE_INLINE bool IsAhead(const data_ptr_t row,
                                const data_ptr_t other) const {
    if constexpr (HAS_NULL) {
      if (!IsValid(row) || !IsValid(other)) {
        return IsValid(row);
      }
    }
    const auto value = Load<T>(row + value_offset);
    const auto other_value = Load<T>(other + value_offset);
    return GREATEST ? GreaterThan::Operation<T>(value, other_value)
                    : GreaterThan::Operation<T>(other_value, value);
  }

  template<typename T, typename NEXT>
  Rows FindDeciding(data_ptr_t row, NEXT& next) const {
    Rows rows;
    T kept{};
    bool is_kept_valid = true;
    for (; row; row = next(row)) {
      const bool is_valid = IsValid(row);
      if (!is_valid && keep != Keep::TWO_DISTINCT) {
        continue;
      }
      const auto value = is_valid ? Load<T>(row + value_offset) : T{};
      if (!rows.first) {
        rows.first = row;
        kept = value;
        is_kept_valid = is_valid;
        continue;
      }
      if (is_valid != is_kept_valid ||
          (is_valid && !Equals::Operation<T>(value, kept))) {
        rows.second = row;
        return rows;
      }
    }
    return rows;
  }

  idx_t column_count;
  idx_t column;
  idx_t value_offset;
  PhysicalType type;
  Keep keep;
  bool can_have_null;
};

class LongJoinChains {
 public:
  void Clear() {
    const absl::MutexLock guard{lock};
    chains.clear();
  }

  template<typename FIND>
  void FindDeciding(const std::span<const data_ptr_t> reached,
                    const std::span<JoinChainRule::Rows> deciding,
                    FIND&& find) {
    irs::containers::FlatHashMap<data_ptr_t, JoinChainRule::Rows> added;
    {
      const absl::ReaderMutexLock guard{lock};
      for (idx_t i = 0; i < reached.size(); i++) {
        const auto known = chains.find(reached[i]);
        if (known == chains.end()) {
          added.try_emplace(reached[i]);
        } else {
          deciding[i] = known->second;
        }
      }
    }
    if (added.empty()) {
      return;
    }
    for (auto& [row, rows] : added) {
      rows = find(row);
    }
    for (idx_t i = 0; i < reached.size(); i++) {
      if (const auto found = added.find(reached[i]); found != added.end()) {
        deciding[i] = found->second;
      }
    }
    const absl::MutexLock guard{lock};
    chains.insert(added.begin(), added.end());
  }

 private:
  absl::Mutex lock;
  irs::containers::FlatHashMap<data_ptr_t, JoinChainRule::Rows> chains
    ABSL_GUARDED_BY(lock);
};

}  // namespace duckdb
