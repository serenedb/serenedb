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

#include "iresearch/arrow/table_function/read_arrow.hpp"

#include "iresearch/arrow/file_scanner/arrow_file_scan.hpp"
#include "iresearch/common/multi_file/multi_file_reader.hpp"
#include "iresearch/common/multi_file/table_function_multi_file.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/table_function.hpp"

namespace duckdb {

namespace ext_arrow {

TableFunction ReadArrowStreamFunction() {
	return TableFunctionMultiFileWrapper::CreateFunction(ReadArrowSingleFileFunction(), Identifier("read_arrow"),
	                                                     ReadArrowMultiFileSettings());
}

void RegisterReadArrowStream(BuiltinFunctions &loader) {
	// Registers the path overload and the list of paths overload, e.g.
	// ['file_1.arrow','file_2.arrow']
	loader.AddFunction(MultiFileReader::CreateFunctionSet(ReadArrowStreamFunction()));
	TableFunctionSet single_file_set("read_single_arrow_file");
	single_file_set.AddFunction(ReadArrowSingleFileFunction());
	loader.AddFunction(std::move(single_file_set));
}

} // namespace ext_arrow
} // namespace duckdb
