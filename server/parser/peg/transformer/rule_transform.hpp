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

namespace duckdb {

class ParseResult;
class PEGTransformer;

template<typename T>
using rule_transform_function_t = T (*)(PEGTransformer& transformer,
                                        ParseResult& parse_result);

template<typename T>
inline constexpr char RESULT_TYPE_ID = 0;

class RuleTransform {
 public:
  RuleTransform() = default;

  template<typename T>
  static RuleTransform Create(rule_transform_function_t<T> function) {
    RuleTransform transform;
    transform.result_type = &RESULT_TYPE_ID<T>;
    transform.function = reinterpret_cast<void (*)()>(function);
    return transform;
  }

  explicit operator bool() const { return function; }

  template<typename T>
  bool Returns() const {
    return result_type == &RESULT_TYPE_ID<T>;
  }

  template<typename T>
  T Run(PEGTransformer& transformer, ParseResult& parse_result) const {
    return reinterpret_cast<rule_transform_function_t<T>>(function)(
      transformer, parse_result);
  }

 private:
  const char* result_type = nullptr;
  void (*function)() = nullptr;
};

}  // namespace duckdb
