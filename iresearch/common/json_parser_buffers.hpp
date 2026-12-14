//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/json_parser_buffers.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/formats/json_ranges.hpp"
#include "iresearch/common/allocator.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/string_util.hpp"
#include "simdjson.h"

#include <string_view>

namespace duckdb {

struct JSONParserBuffers {
	explicit JSONParserBuffers(irs::TrackedAllocator<> allocator_p)
	    : allocator(allocator_p), callbacks {Allocate, Deallocate, this} {
	}

	static void *Allocate(void *context, size_t size) noexcept {
		auto &buffers = *static_cast<JSONParserBuffers *>(context);
		try {
			return buffers.allocator.AllocateData(size);
		} catch (std::exception &ex) {
			buffers.error = ErrorData(ex);
			return nullptr;
		}
	}
	static void Deallocate(void *context, void *pointer, size_t size) noexcept {
		static_cast<JSONParserBuffers *>(context)->allocator.FreeData(static_cast<data_ptr_t>(pointer), size);
	}

	void ThrowIfFailed(simdjson::error_code code) {
		if (code == simdjson::MEMALLOC && error.HasError()) [[unlikely]] {
			ThrowError();
		}
	}
	[[noreturn, gnu::noinline]] void ThrowError() {
		auto failure = std::move(error);
		error = ErrorData();
		failure.Throw();
	}

	irs::TrackedAllocator<> allocator;
	simdjson::buffer_allocator callbacks;
	ErrorData error;
};

inline std::string_view TrimJSONToken(std::string_view token) {
	while (!token.empty() && IsJsonSpace(token.back())) {
		token.remove_suffix(1);
	}
	return token;
}

} // namespace duckdb
