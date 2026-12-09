//===----------------------------------------------------------------------===//
//                         DuckDB - arrow
//
// arrow_extension.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/main/database.hpp"
#include "iresearch/main/extension/extension_loader.hpp"

namespace duckdb {

class ArrowExtension : public Extension {
public:
	void Load(ExtensionLoader &db) override;
	std::string Name() override;
	std::string Version() const override;
};

} // namespace duckdb
