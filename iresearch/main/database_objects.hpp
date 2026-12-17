//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/database_objects.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/strings/str_cat.h>
#include <absl/synchronization/mutex.h>

#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {

class DatabaseObjects {
public:
	template <class T>
	std::shared_ptr<T> Get(std::string_view key) {
		const absl::MutexLock guard(lock);
		const auto entry = objects.find(MakeKey<T>(key));
		return entry == objects.end() ? nullptr : std::static_pointer_cast<T>(entry->second);
	}

	template <class T, class... ARGS>
	std::shared_ptr<T> GetOrCreate(std::string_view key, ARGS &&...args) {
		if (auto object = Get<T>(key)) {
			return object;
		}
		auto created = std::make_shared<T>(std::forward<ARGS>(args)...);
		const absl::MutexLock guard(lock);
		return std::static_pointer_cast<T>(objects.try_emplace(MakeKey<T>(key), std::move(created)).first->second);
	}

	void Clear() {
		Objects dropped;
		const absl::MutexLock guard(lock);
		std::swap(dropped, objects);
	}

private:
	using Objects = irs::containers::NodeHashMap<std::string, std::shared_ptr<void>>;

	template <class T>
	static std::string MakeKey(std::string_view key) {
		return absl::StrCat(T::ObjectType(), "-", key);
	}

	absl::Mutex lock;
	Objects objects ABSL_GUARDED_BY(lock);
};

} // namespace duckdb
