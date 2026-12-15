//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/extension_callback_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/atomic.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/common/optional_ptr.hpp"
#include <memory>
#include <vector>

namespace duckdb {

class ClientContext;
class DatabaseInstance;
class ExtensionCallback;
struct ExtensionCallbackRegistry;

template <class T>
class ExtensionCallbackIteratorHelper;

class ExtensionCallbackManager {
public:
	ExtensionCallbackManager();
	~ExtensionCallbackManager();

	static ExtensionCallbackManager &Get(ClientContext &context);
	static ExtensionCallbackManager &Get(DatabaseInstance &db);
	static const ExtensionCallbackManager &Get(const ClientContext &context);

	void Register(std::shared_ptr<ExtensionCallback> extension);

	ExtensionCallbackIteratorHelper<std::shared_ptr<ExtensionCallback>> ExtensionCallbacks() const;

private:
	ExtensionCallbackRegistry &NextVersion();
	void Publish(ExtensionCallbackRegistry &registry);
	const ExtensionCallbackRegistry &Current() const;

	absl::Mutex registry_lock;
	std::atomic<ExtensionCallbackRegistry *> callback_registry;
	std::vector<std::unique_ptr<ExtensionCallbackRegistry>> registry_versions;
};

template <class T>
class ExtensionCallbackIteratorHelper {
public:
	explicit ExtensionCallbackIteratorHelper(const std::vector<T> &vec);
	~ExtensionCallbackIteratorHelper();

private:
	const std::vector<T> &vec;

public:
	typename std::vector<T>::const_iterator begin() { // NOLINT: match stl API
		return vec.cbegin();
	}
	typename std::vector<T>::const_iterator end() { // NOLINT: match stl API
		return vec.cend();
	}
};

} // namespace duckdb
