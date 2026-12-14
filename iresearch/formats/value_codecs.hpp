//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/formats/value_codecs.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/error_data.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/main/client_context.hpp"

namespace duckdb {

enum class ValueRendering : uint8_t { NATIVE, POSTGRES };

class ValueDecoder {
public:
	virtual ~ValueDecoder() = default;

	virtual bool Decode(Vector &text, Vector &out, idx_t offset, idx_t count, ErrorData &error) = 0;
};

ValueRendering ValueRenderingFromString(const std::string &name, const std::string &option);
std::unique_ptr<ValueDecoder> MakeValueDecoder(ClientContext &context, const LogicalType &type, ValueRendering rendering);

} // namespace duckdb
