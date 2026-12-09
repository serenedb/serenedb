//===----------------------------------------------------------------------===//
//                         DuckDB
//
// parquet_extension.hpp
//
//
//===----------------------------------------------------------------------===/

#pragma once

#include <string>

#include "iresearch/duckdb.hpp"
#include "iresearch/main/extension.hpp"

namespace duckdb {
class ExtensionLoader;

class ParquetExtension : public Extension {
public:
	void Load(ExtensionLoader &loader) override;
	std::string Name() override;
	std::string Version() const override;
};

} // namespace duckdb
