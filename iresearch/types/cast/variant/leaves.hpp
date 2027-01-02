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

#include <array>
#include <cstdint>
#include <limits>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/variant/type_axis.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

class VariantLeaves {
 public:
  struct Place {
    uint32_t group;
    uint32_t index;
  };

  struct Cast {
    Vector result;
    bool all_converted;
  };

  VariantLeaves() { _groups_by_type.fill(kNoGroup); }

  template<typename Node>
  IRS_FORCE_INLINE Place Add(const Node& node, VariantLogicalType type_id) {
    return irs::ResolveOr<FixedVariantTypes>(
      type_id,
      [&]<typename T> IRS_FORCE_INLINE {
        return AddValue(GroupOf(type_id), node.template GetData<T>());
      },
      [&] { return AddOther(node, type_id); });
  }

  Place Add(const VariantFixedValues& values, size_t count) {
    return AddBytes(GroupOf(values.type_id), values.data,
                    count * values.value_size, static_cast<uint32_t>(count));
  }

  size_t size() const { return _groups.size(); }
  const LogicalType& TypeOf(size_t group) const { return _groups[group].type; }
  Vector Values(size_t group) const;

  static Cast CastTo(Vector& values, idx_t count, const LogicalType& type,
                     optional_ptr<ClientContext> client);

 private:
  static constexpr uint32_t kNoGroup = std::numeric_limits<uint32_t>::max();

  struct Group {
    LogicalType type;
    uint32_t count = 0;
    irs::ScratchVector<data_t> values;
  };

  template<typename Node>
  Place AddOther(const Node& node, VariantLogicalType type_id) {
    switch (type_id) {
      case VariantLogicalType::BOOL_TRUE:
      case VariantLogicalType::BOOL_FALSE:
        return AddValue(GroupOf(VariantLogicalType::BOOL_TRUE),
                        type_id == VariantLogicalType::BOOL_TRUE);
      case VariantLogicalType::DECIMAL: {
        const auto decimal = node.GetDecimal();
        const auto group = GroupOf(decimal);
        return irs::Resolve<DecimalTypes>(
          decimal.GetPhysicalType(), [&]<typename T> IRS_FORCE_INLINE {
            return AddValue(group, decimal.template GetValue<T>());
          });
      }
      default:
        return AddValue(GroupOf(type_id), node.GetString());
    }
  }

  template<typename T>
  IRS_FORCE_INLINE Place AddValue(uint32_t group, const T& value) {
    return AddBytes(group, const_data_ptr_cast(&value), sizeof(T), 1);
  }

  IRS_FORCE_INLINE Place AddBytes(uint32_t index, const_data_ptr_t values,
                                  size_t size, uint32_t count) {
    auto& group = _groups[index];
    const auto begin = group.values.size();
    group.values.resize(begin + size);
    memcpy(group.values.data() + begin, values, size);
    return {index, std::exchange(group.count, group.count + count)};
  }

  uint32_t GroupOf(VariantLogicalType type_id) {
    auto& group = _groups_by_type[static_cast<uint8_t>(type_id)];
    if (group == kNoGroup) [[unlikely]] {
      group = AddGroup(VariantTypes::ToSQL(type_id));
    }
    return group;
  }
  uint32_t GroupOf(const VariantDecimalData& decimal);
  uint32_t AddGroup(LogicalType type);

  std::vector<Group> _groups;
  std::array<uint32_t, static_cast<size_t>(VariantLogicalType::ENUM_SIZE)>
    _groups_by_type;
};

}  // namespace duckdb
