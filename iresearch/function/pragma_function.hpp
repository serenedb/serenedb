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

#include <string>
#include <utility>

#include "iresearch/function/function.hpp"

namespace duckdb {

using pragma_query_t = std::string (*)(ClientContext& context,
                                       const FunctionParameters& parameters);
using pragma_function_t = void (*)(ClientContext& context,
                                   const FunctionParameters& parameters);

class PragmaFunction : public SimpleFunction {
 public:
  PragmaFunction(Identifier name, pragma_query_t query,
                 FunctionSignature signature = {})
    : SimpleFunction{std::move(name), std::move(signature)}, query{query} {}
  PragmaFunction(Identifier name, pragma_function_t function,
                 FunctionSignature signature = {})
    : SimpleFunction{std::move(name), std::move(signature)},
      function{function} {}

  std::string ToString() const;

  pragma_query_t query = nullptr;
  pragma_function_t function = nullptr;
};

}  // namespace duckdb
