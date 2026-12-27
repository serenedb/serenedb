////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <cstdint>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"

namespace sdb::pg {

struct ColumnType {
  uint32_t oid;
  int32_t typmod;
  int16_t len;
  bool byval;
  char align;
  char storage;
  int32_t collation;
  int16_t ndims;
};

ColumnType DescribeColumnType(const duckdb::LogicalType& type);

struct KeyOperators {
  int64_t between = 0;
  int64_t referenced = 0;
  int64_t key = 0;
};

KeyOperators KeyOperatorsOf(const duckdb::LogicalType& referenced,
                            const duckdb::LogicalType& key);

duckdb::LogicalType Oid2Type(uint64_t oid, duckdb::ClientContext& context);

}  // namespace sdb::pg
