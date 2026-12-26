////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/types.hpp"

namespace duckdb {
struct CastParameters;

//! The Blob class is a static class that holds helper functions for the Blob type.
class Blob {
public:
	static bool OctalDigit(char c, char last = '7') {
		return c >= '0' && c <= last;
	}

public:
	//! Returns the string size of a blob -> string conversion
	DUCKDB_API static idx_t GetStringSize(string_t blob);
	//! Converts a blob to a string, writing the output to the designated output string.
	//! The string needs to have space for at least GetStringSize(blob) bytes.
	DUCKDB_API static void ToString(string_t blob, char *output);
	//! Convert a blob object to a string
	DUCKDB_API static std::string ToString(string_t blob);

	//! Returns the blob size of a string -> blob conversion
	DUCKDB_API static bool TryGetBlobSize(string_t str, idx_t &result_size, CastParameters &parameters);
	DUCKDB_API static idx_t GetBlobSize(string_t str, CastParameters &parameters);
	//! Convert a string to a blob. This function should ONLY be called after calling GetBlobSize, since it does NOT
	//! perform data validation.
	DUCKDB_API static void ToBlob(string_t str, data_ptr_t output);
	DUCKDB_API static bool TryToBlob(string_t str, data_ptr_t output, idx_t &size, CastParameters &parameters);
	//! Convert a string object to a blob
	DUCKDB_API static std::string ToBlob(string_t str);
	DUCKDB_API static std::string ToBlob(string_t str, CastParameters &parameters);

	// base 64 conversion functions
	DUCKDB_API static std::string ToBase64(string_t blob);
	//! Returns the string size of a blob -> base64 conversion
	DUCKDB_API static idx_t ToBase64Size(string_t blob);
	//! Converts a blob to a base64 string, output should have space for at least ToBase64Size(blob) bytes
	DUCKDB_API static void ToBase64(string_t blob, char *output);

	DUCKDB_API static std::string FromBase64(string_t blob);
	//! Returns an upper bound on the decoded size of a base64 string -> blob conversion
	DUCKDB_API static idx_t FromBase64Size(string_t str);
	//! Converts a base64 string to a blob; output must have space for at least FromBase64Size(str) bytes.
	//! Returns the exact number of bytes written (ASCII whitespace in the input is ignored, so this can be
	//! smaller than output_size).
	DUCKDB_API static idx_t FromBase64(string_t str, data_ptr_t output, idx_t output_size);
};
} // namespace duckdb
