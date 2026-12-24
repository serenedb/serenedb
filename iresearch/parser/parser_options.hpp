//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parser_options.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/enums/identifier_case_mode.hpp"
#include "iresearch/common/optional_ptr.hpp"

namespace duckdb {
class ClientContext;
struct CompiledGrammar;

struct ParserOptions {
private:
	ParserOptions() {
	}
	friend class ClientContext;

public:
	//! Explicit configuration for parsing without a client context.
	DUCKDB_API static ParserOptions Builtin();

public:
	IdentifierCaseMode identifier_case_mode = IdentifierCaseMode::PRESERVE_CASE;
	bool integer_division = false;
	optional_ptr<const CompiledGrammar> grammar;
	optional_ptr<ClientContext> context;
};

} // namespace duckdb
