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
