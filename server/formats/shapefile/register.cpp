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

#include "server/formats/shapefile/read_shapefile.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/builtin/modules.hpp"

namespace duckdb {

void RegisterShapefile(BuiltinFunctions& loader) {
  loader.AddFunction(ReadShapefile::GetFunctionSet());
  loader.AddFunction(ShapefileMetadata::GetFunctionSet());
  auto copy = ReadShapefile::GetCopyFunction();
  loader.AddFunction(copy);
  copy.SetName("shp");
  loader.AddFunction(std::move(copy));
}

}  // namespace duckdb
