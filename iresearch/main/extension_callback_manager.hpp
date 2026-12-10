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
class OperatorExtension;
class OptimizerExtension;
class PlannerExtension;
class ProfilerExtension;
class StorageExtension;
struct ExtensionCallbackRegistry;

template <class T>
class ExtensionCallbackIteratorHelper;

class ExtensionCallbackManager {
public:
	ExtensionCallbackManager();
	~ExtensionCallbackManager();

	void AddExtensionSchema(const Identifier &schema);
	vector<string> GetExtensionSchemas() const;

	static ExtensionCallbackManager &Get(ClientContext &context);
	static ExtensionCallbackManager &Get(DatabaseInstance &db);
	static const ExtensionCallbackManager &Get(const ClientContext &context);

	void Register(PlannerExtension extension);
	void Register(OptimizerExtension extension);
	void Register(shared_ptr<OperatorExtension> extension);
	void Register(const string &name, shared_ptr<StorageExtension> extension);
	void Register(shared_ptr<ExtensionCallback> extension);
	void Register(const string &name, shared_ptr<ProfilerExtension> extension);

	ExtensionCallbackIteratorHelper<shared_ptr<OperatorExtension>> OperatorExtensions() const;
	ExtensionCallbackIteratorHelper<OptimizerExtension> OptimizerExtensions() const;
	ExtensionCallbackIteratorHelper<PlannerExtension> PlannerExtensions() const;
	ExtensionCallbackIteratorHelper<shared_ptr<ExtensionCallback>> ExtensionCallbacks() const;
	optional_ptr<StorageExtension> FindStorageExtension(const string &name) const;
	optional_ptr<ProfilerExtension> FindProfilerExtension(const string &name) const;

private:
	ExtensionCallbackRegistry &NextVersion();
	void Publish(ExtensionCallbackRegistry &registry);
	const ExtensionCallbackRegistry &Current() const;

	mutex registry_lock;
	atomic<ExtensionCallbackRegistry *> callback_registry;
	vector<unique_ptr<ExtensionCallbackRegistry>> registry_versions;
	vector<string> extension_schemas;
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
