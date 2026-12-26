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

#include <optional>

#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/operator/comparison_operators.hpp"
#include "iresearch/common/types.hpp"

namespace duckdb {

class JoinChainRule {
 public:
  static std::optional<JoinChainRule> Create(ExpressionType comparison,
                                             PhysicalType type,
                                             idx_t value_offset,
                                             idx_t pointer_offset) {
    switch (type) {
      case PhysicalType::LIST:
      case PhysicalType::STRUCT:
      case PhysicalType::ARRAY:
        return {};
      default:
        break;
    }
    switch (comparison) {
      case ExpressionType::COMPARE_LESSTHAN:
      case ExpressionType::COMPARE_LESSTHANOREQUALTO:
        return JoinChainRule(Keep::GREATEST, type, value_offset,
                             pointer_offset);
      case ExpressionType::COMPARE_GREATERTHAN:
      case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
        return JoinChainRule(Keep::SMALLEST, type, value_offset,
                             pointer_offset);
      case ExpressionType::COMPARE_NOTEQUAL:
      case ExpressionType::COMPARE_DISTINCT_FROM:
        return JoinChainRule(Keep::TWO_DIFFERENT, type, value_offset,
                             pointer_offset);
      default:
        return {};
    }
  }

  PhysicalType GetType() const { return type; }

  template<typename T>
  bool Link(const data_ptr_t row, const data_ptr_t head) const {
    const auto value = Load<T>(row + value_offset);
    const auto kept = Load<T>(head + value_offset);
    uint64_t next = 0;
    switch (keep) {
      case Keep::GREATEST:
        if (!GreaterThan::Operation<T>(value, kept)) {
          return false;
        }
        break;
      case Keep::SMALLEST:
        if (!GreaterThan::Operation<T>(kept, value)) {
          return false;
        }
        break;
      case Keep::TWO_DIFFERENT:
        if (Load<uint64_t>(head + pointer_offset) != 0 ||
            Equals::Operation<T>(value, kept)) {
          return false;
        }
        next = cast_pointer_to_uint64(head);
        break;
    }
    Store<uint64_t>(next, row + pointer_offset);
    return true;
  }

 private:
  enum class Keep : uint8_t {
    GREATEST,
    SMALLEST,
    TWO_DIFFERENT,
  };

  JoinChainRule(Keep keep, PhysicalType type, idx_t value_offset,
                idx_t pointer_offset)
    : value_offset(value_offset),
      pointer_offset(pointer_offset),
      type(type),
      keep(keep) {}

  idx_t value_offset;
  idx_t pointer_offset;
  PhysicalType type;
  Keep keep;
};

}  // namespace duckdb
