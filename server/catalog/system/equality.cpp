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

#include "server/catalog/system/equality.hpp"

#include <absl/algorithm/container.h>

#include <iterator>
#include <utility>

#include "server/catalog/types/mapping.hpp"

namespace sdb::pg {
namespace {

struct EqualityOperator {
  int32_t left;
  int32_t right;
  int32_t oid;
};

constexpr EqualityOperator kEqualityOperators[] = {
#include "server/catalog/system/generated/equality_operators.gen.inc"
};

int32_t ComparedAs(const duckdb::LogicalType& type) {
  if (type.id() == duckdb::LogicalTypeId::ENUM) {
    return irs::pg::kAnyenum;
  }
  if (irs::pg::IsArrayDimension(type)) {
    return irs::pg::kAnyarray;
  }
  const auto oid = irs::pg::CatalogTypeOid(type.Base());
  return oid == irs::pg::kVarchar ? irs::pg::kText : static_cast<int32_t>(oid);
}

int64_t OperatorOf(int32_t left, int32_t right) {
  const auto it =
    absl::c_find_if(kEqualityOperators, [&](const EqualityOperator& each) {
      return each.left == left && each.right == right;
    });
  return it == std::end(kEqualityOperators) ? 0 : it->oid;
}

}  // namespace

int64_t EqualityOf(const duckdb::LogicalType& left,
                   const duckdb::LogicalType& right) {
  return OperatorOf(ComparedAs(left), ComparedAs(right));
}

bool HaveCommonEquality(const duckdb::LogicalType& left,
                        const duckdb::LogicalType& right) {
  const auto one = ComparedAs(left);
  const auto other = ComparedAs(right);
  return one != other && OperatorOf(one, other) != 0;
}

}  // namespace sdb::pg
