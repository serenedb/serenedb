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

#include "iresearch/common/sorting/sort_key_boundary.hpp"
#include "iresearch/execution/aggregate_hashtable.hpp"
#include "iresearch/planner/group_limit.hpp"

namespace duckdb {

class GroupBoundKeys {
 public:
  virtual ~GroupBoundKeys() = default;

  virtual bool Add(DataChunk& groups,
                   const std::vector<OrderModifiers>& order) = 0;
  virtual string_t LimitKey() = 0;
  virtual void MayRepeat() = 0;
};

class AdmittedGroups {
 public:
  idx_t Add(GroupedAggregateHashTable& table, DataChunk& groups,
            DataChunk& payload, const std::vector<idx_t>& filter,
            const SelectionVector& sel, idx_t admitted);

 private:
  DataChunk admitted_groups;
  DataChunk admitted_payload;
};

class GroupLimitBound {
 public:
  GroupLimitBound(const std::vector<LogicalType>& group_types,
                  const GroupLimit& group_limit, bool unique_keys);

  static std::unique_ptr<GroupLimitBound> TryCreate(
    const std::vector<LogicalType>& group_types, const GroupLimit& group_limit);

  idx_t Limit() const { return limit; }
  idx_t SortKeyWidth() const { return key_width; }
  const std::vector<column_t>& Columns() const { return columns; }
  const std::vector<LogicalType>& Types() const { return types; }
  const std::vector<OrderModifiers>& Order() const { return order; }
  const SortKeyBoundary& Boundary() const { return boundary; }

  std::unique_ptr<GroupBoundKeys> CreateKeys(Allocator& allocator) const;
  void PublishKey(string_t key) { boundary.Update(key); }
  void Reset() { boundary.Reset(); }

 private:
  std::vector<column_t> columns;
  std::vector<LogicalType> types;
  std::vector<OrderModifiers> order;
  idx_t limit;
  idx_t key_width;
  SortKeyBoundary boundary;
};

class GroupLimitBoundFilter {
 public:
  GroupLimitBoundFilter(Allocator& allocator, const GroupLimitBound& bound);

  idx_t Admit(const GroupLimitBound& bound, DataChunk& groups,
              SelectionVector& sel);
  idx_t SelectBefore(DataChunk& ordered_groups, SelectionVector& sel);
  bool Filtered() const { return filtered; }

 private:
  SortKeyBoundaryFilter filter;
  DataChunk ordered;
  bool filtered = false;
};

class GroupLimitBoundSink {
 public:
  GroupLimitBoundSink(Allocator& allocator, const GroupLimitBound& bound);

  idx_t Admit(const GroupLimitBound& bound, DataChunk& groups,
              SelectionVector& sel) {
    return admission.Admit(bound, groups, sel);
  }
  void AddNewGroups(GroupLimitBound& bound, GroupedAggregateHashTable& ht,
                    idx_t new_groups,
                    const std::vector<LogicalType>& group_types,
                    bool abandoned);

 private:
  void Add(GroupLimitBound& bound, DataChunk& groups);

  GroupLimitBoundFilter admission;
  DataChunk ordered;
  SelectionVector candidate_sel;
  DataChunk candidate_groups;
  DataChunk new_group_chunk;
  std::unique_ptr<GroupBoundKeys> keys;
  idx_t table_groups = 0;
  idx_t created_groups = 0;
};

}  // namespace duckdb
