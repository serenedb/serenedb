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

#include <utility>

#include "server/formats/flatgeobuf/read_flatgeobuf.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/builtin/modules.hpp"

namespace duckdb {

void RegisterFlatGeobuf(BuiltinFunctions& loader) {
  loader.AddFunction(ReadFlatGeobuf::GetFunctionSet());
  loader.AddFunction(FlatGeobufMetadata::GetFunctionSet());
  auto copy = ReadFlatGeobuf::GetCopyFunction();
  loader.AddFunction(copy);
  copy.SetName("fgb");
  loader.AddFunction(std::move(copy));
}

}  // namespace duckdb
