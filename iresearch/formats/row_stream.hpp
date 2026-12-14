//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/formats/row_stream.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/formats/row_ranges.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_context_state.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

class RowStreamState : public ClientContextState {
public:
	explicit RowStreamState(std::shared_ptr<RowSource> source_p) : source(std::move(source_p)) {
	}

	std::shared_ptr<RowSource> source;
};

inline std::string RowStreamKey(std::string_view path) {
	return absl::StrCat("row_stream:", path);
}

inline std::shared_ptr<RowSource> FindRowStream(ClientContext &context, std::string_view path) {
	auto state = context.registered_state->Get<RowStreamState>(RowStreamKey(path));
	return state ? state->source : nullptr;
}

} // namespace duckdb
