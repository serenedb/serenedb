//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/external_dependencies.hpp
//
//
//===----------------------------------------------------------------------===//

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/utils/down_cast.hpp"
#include <functional>

#pragma once

namespace duckdb {

class DependencyItem : public irs::utils::Castable {
public:
	virtual ~DependencyItem() {};
};

using dependency_scan_t = std::function<void(const std::string &name, std::shared_ptr<DependencyItem> item)>;

class ExternalDependency {
public:
	explicit ExternalDependency() {
	}
	~ExternalDependency() {
	}

public:
	void AddDependency(const std::string &name, std::shared_ptr<DependencyItem> item) {
		objects[name] = std::move(item);
	}
	std::shared_ptr<DependencyItem> GetDependency(const std::string &name) const {
		auto it = objects.find(name);
		if (it == objects.end()) {
			return nullptr;
		}
		return it->second;
	}
	void ScanDependencies(const dependency_scan_t &callback) {
		for (auto &kv : objects) {
			callback(kv.first, kv.second);
		}
	}

private:
	//! The objects encompassed by this dependency
	case_insensitive_map_t<std::shared_ptr<DependencyItem>> objects;
};

} // namespace duckdb
