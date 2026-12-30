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

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

enum class ValueRendering : uint8_t {
  NATIVE,
  POSTGRES,
};

class ValueDecoder {
 public:
  virtual ~ValueDecoder() = default;

  virtual bool Decode(Vector& text, Vector& out, idx_t offset, idx_t count,
                      irs::pg::SqlErrorData& error) = 0;
};

ValueRendering ValueRenderingFromString(const std::string& name,
                                        const std::string& option);
std::unique_ptr<ValueDecoder> MakeValueDecoder(ClientContext& context,
                                               const LogicalType& type,
                                               ValueRendering rendering);

}  // namespace duckdb
