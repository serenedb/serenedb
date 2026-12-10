//===----------------------------------------------------------------------===//
//                         DuckDB
//
// json_source.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/enums/file_compression_type.hpp"
#include "iresearch/common/open_file_info.hpp"
#include "iresearch/formats/row_input.hpp"
#include "iresearch/main/client_context.hpp"

namespace duckdb {

class JsonSource : public ScanFile {
public:
	JsonSource(ClientContext &context, OpenFileInfo file, FileCompressionType compression);
};

} // namespace duckdb
