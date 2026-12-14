//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/profiler_extension.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/main/extension_callback_manager.hpp"

#include <functional>

namespace duckdb {
struct DBConfig;
class ClientContext;
class TreeRenderer;

//! Factory that creates and configures a TreeRenderer for a given client context
using create_tree_renderer_t = std::function<std::unique_ptr<TreeRenderer>(ClientContext &context)>;

//! A ProfilerExtension registers a pluggable tree renderer for a profiler / EXPLAIN output format
class ProfilerExtension {
public:
	//! Creates the renderer for the registered format name
	create_tree_renderer_t create_renderer = nullptr;

	static void Register(DBConfig &config, const std::string &format_name, std::shared_ptr<ProfilerExtension> extension);
	static optional_ptr<ProfilerExtension> Find(const ClientContext &context, const std::string &format_name);
};

} // namespace duckdb
