#pragma once

#include "iresearch/duckdb.hpp"

namespace duckdb {

class SpatialExtension final : public Extension {
public:
	void Load(ExtensionLoader &loader) override;
	std::string Name() override;
};

} // namespace duckdb
