//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/profiler/profiler_print_format.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <string>

namespace duckdb {

//! ProfilerPrintFormat identifies an EXPLAIN / profiler output format by name (e.g. "json", "text").
struct ProfilerPrintFormat {
	ProfilerPrintFormat() : format("default") {
	}
	explicit ProfilerPrintFormat(std::string format) : format(std::move(format)) {
	}

	//! Named formats.
	static ProfilerPrintFormat Default() {
		return ProfilerPrintFormat("default");
	}
	static ProfilerPrintFormat Text() {
		return ProfilerPrintFormat("text");
	}
	static ProfilerPrintFormat JSON() {
		return ProfilerPrintFormat("json");
	}
	static ProfilerPrintFormat HTML() {
		return ProfilerPrintFormat("html");
	}
	static ProfilerPrintFormat Graphviz() {
		return ProfilerPrintFormat("graphviz");
	}
	static ProfilerPrintFormat YAML() {
		return ProfilerPrintFormat("yaml");
	}
	static ProfilerPrintFormat Mermaid() {
		return ProfilerPrintFormat("mermaid");
	}

	bool operator==(const ProfilerPrintFormat &other) const {
		return format == other.format;
	}
	bool operator!=(const ProfilerPrintFormat &other) const {
		return !(*this == other);
	}

	//! The canonical (lowercase) format name.
	const std::string &ToString() const {
		return format;
	}

	std::string format;
};

} // namespace duckdb
