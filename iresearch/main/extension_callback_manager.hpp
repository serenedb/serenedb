//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/extension_callback_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/mutex.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/shared_ptr.hpp"
#include "iresearch/common/unique_ptr.hpp"
#include "iresearch/common/vector.hpp"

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

	void Register(shared_ptr<ExtensionCallback> extension);

	ExtensionCallbackIteratorHelper<shared_ptr<ExtensionCallback>> ExtensionCallbacks() const;

private:
	ExtensionCallbackRegistry &NextVersion();
	void Publish(ExtensionCallbackRegistry &registry);
	const ExtensionCallbackRegistry &Current() const;

	mutex registry_lock;
	atomic<ExtensionCallbackRegistry *> callback_registry;
	vector<unique_ptr<ExtensionCallbackRegistry>> registry_versions;
};

template <class T>
class ExtensionCallbackIteratorHelper {
public:
	explicit ExtensionCallbackIteratorHelper(const vector<T> &vec);
	~ExtensionCallbackIteratorHelper();

private:
	const vector<T> &vec;

public:
	typename vector<T>::const_iterator begin() { // NOLINT: match stl API
		return vec.cbegin();
	}
	typename vector<T>::const_iterator end() { // NOLINT: match stl API
		return vec.cend();
	}
};

} // namespace duckdb
