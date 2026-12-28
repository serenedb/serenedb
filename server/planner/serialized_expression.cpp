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

#include "server/planner/serialized_expression.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "server/catalog/oid.hpp"

namespace duckdb {

SerializedExpression SerializedExpression::Of(const Expression& expression) {
  SerializedExpression serialized;
  auto& types = serialized.types;
  const auto number = [&](const LogicalType& type) -> sdb::catalog::Oid {
    if (sdb::catalog::IsBuiltin(type.Oid())) {
      return 0;
    }
    const auto known = absl::c_find_if(types, [&](const auto& other) {
      return other.EqualsIncludingCollation(type);
    });
    const auto place = known - types.begin();
    if (known == types.end()) {
      types.push_back(type);
    }
    return static_cast<sdb::catalog::Oid>(place + 1);
  };
  MemoryStream stream;
  BinarySerializer serializer{stream};
  serializer.number_of_type.emplace(number);
  serializer.Begin();
  expression.Serialize(serializer);
  serializer.End();
  serialized.bytes.assign(reinterpret_cast<const char*>(stream.GetData()),
                          stream.GetPosition());
  return serialized;
}

std::unique_ptr<Expression> SerializedExpression::Read(
  ClientContext& context) const {
  const auto find_type = [&](sdb::catalog::Oid number) {
    return types[number - 1];
  };
  MemoryStream stream{
    reinterpret_cast<data_ptr_t>(const_cast<char*>(bytes.data())),
    bytes.size()};
  BinaryDeserializer deserializer{stream};
  deserializer.Set<ClientContext&>(context);
  deserializer.Set(FindType{find_type});
  return deserializer.Deserialize<Expression>();
}

bool SerializedExpression::operator==(const SerializedExpression& other) const {
  return bytes == other.bytes &&
         absl::c_equal(types, other.types,
                       [](const auto& type, const auto& same) {
                         return type.EqualsIncludingCollation(same);
                       });
}

}  // namespace duckdb
