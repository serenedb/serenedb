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

#include <memory>

#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "server/catalog/object.hpp"

namespace sdb::catalog {

void WriteObject(duckdb::BinarySerializer& sink, const Object& object);
std::shared_ptr<Object> ReadObject(duckdb::BinaryDeserializer& source);
void WriteChange(duckdb::BinarySerializer& sink, const Object& before,
                 const Object& after);
void ReadChange(duckdb::BinaryDeserializer& source, Object& object);

}  // namespace sdb::catalog
