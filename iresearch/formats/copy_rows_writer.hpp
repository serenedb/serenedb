//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/formats/copy_rows_writer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/enums/file_compression_type.hpp"
#include "iresearch/common/message_buffer.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/function/copy_function.hpp"
#include "iresearch/function/encoding_function.hpp"

#include <optional>
#include <string_view>

namespace duckdb {

class CopyRowsEncoder {
public:
	virtual ~CopyRowsEncoder() = default;
	virtual void Encode(DataChunk &chunk, message::Buffer &out) = 0;
	virtual void Finish(message::Buffer &out) {
	}
};

class CopyRowsBindData : public TableFunctionData {
public:
	virtual unique_ptr<CopyRowsEncoder> MakeEncoder(ClientContext &context) const = 0;
	virtual void WriteHeader(ClientContext &context, message::Buffer &out) const {
	}
	virtual void WriteHeaderRows(ClientContext &context, message::Buffer &out) const {
	}
	virtual void WriteTrailer(bool rows, message::Buffer &out) const {
	}
	virtual FileCompressionType Compression() const {
		return FileCompressionType::AUTO_DETECT;
	}
	virtual optional<int64_t> CompressionLevel() const {
		return nullopt;
	}
	virtual std::string_view RowSeparator() const {
		return {};
	}
	virtual std::optional<TextEncoding> Encoding() const {
		return std::nullopt;
	}
	virtual optional_idx DesiredBatchSize() const {
		return optional_idx();
	}
	virtual bool WholeDocument() const {
		return false;
	}
};

void SetCopyRowsCallbacks(CopyFunction &function);

} // namespace duckdb
