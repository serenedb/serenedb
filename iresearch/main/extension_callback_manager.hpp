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
	std::vector<std::string> GetExtensionSchemas() const;

	static ExtensionCallbackManager &Get(ClientContext &context);
	static ExtensionCallbackManager &Get(DatabaseInstance &db);
	static const ExtensionCallbackManager &Get(const ClientContext &context);

	void Register(PlannerExtension extension);
	void Register(OptimizerExtension extension);
	void Register(std::shared_ptr<OperatorExtension> extension);
	void Register(const std::string &name, std::shared_ptr<StorageExtension> extension);
	void Register(std::shared_ptr<ExtensionCallback> extension);
	void Register(const std::string &name, std::shared_ptr<ProfilerExtension> extension);

	ExtensionCallbackIteratorHelper<std::shared_ptr<OperatorExtension>> OperatorExtensions() const;
	ExtensionCallbackIteratorHelper<OptimizerExtension> OptimizerExtensions() const;
	ExtensionCallbackIteratorHelper<PlannerExtension> PlannerExtensions() const;
	ExtensionCallbackIteratorHelper<std::shared_ptr<ExtensionCallback>> ExtensionCallbacks() const;
	optional_ptr<StorageExtension> FindStorageExtension(const std::string &name) const;
	optional_ptr<ProfilerExtension> FindProfilerExtension(const std::string &name) const;

private:
	ExtensionCallbackRegistry &NextVersion();
	void Publish(ExtensionCallbackRegistry &registry);
	const ExtensionCallbackRegistry &Current() const;

	absl::Mutex registry_lock;
	std::atomic<ExtensionCallbackRegistry *> callback_registry;
	std::vector<std::unique_ptr<ExtensionCallbackRegistry>> registry_versions;
	std::vector<std::string> extension_schemas;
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
