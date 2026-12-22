//===----------------------------------------------------------------------===//
//                         DuckDB
//
// json_source.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/io/files/compression_type.hpp"
#include "iresearch/io/files/open_file_info.hpp"
#include "server/formats/rows/input.hpp"
#include "server/session/client_context.hpp"

namespace duckdb {

class JsonSource : public ScanFile {
public:
	JsonSource(ClientContext &context, OpenFileInfo file, FileCompressionType compression);
};

} // namespace duckdb
