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

#include "server/formats/arrow/scanner/read_arrow.hpp"

#include "server/formats/arrow/scanner/file_scan.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/table_function.hpp"

namespace duckdb {
namespace ext_arrow {

TableFunction ReadArrowStreamFunction() {
  return TableFunctionMultiFileWrapper::CreateFunction(
    ReadArrowSingleFileFunction(), Identifier("read_arrow"),
    ReadArrowMultiFileSettings());
}

void RegisterReadArrowStream(BuiltinFunctions& loader) {
  // Registers the path overload and the list of paths overload, e.g.
  // ['file_1.arrow','file_2.arrow']
  loader.AddFunction(
    MultiFileReader::CreateFunctionSet(ReadArrowStreamFunction()));
  TableFunctionSet single_file_set("read_single_arrow_file");
  single_file_set.AddFunction(ReadArrowSingleFileFunction());
  loader.AddFunction(std::move(single_file_set));
}

}  // namespace ext_arrow
}  // namespace duckdb
