#include "iresearch/main/extension_callback_manager.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/planner/extension_callback.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/database.hpp"

namespace duckdb {

struct ExtensionCallbackRegistry {
	//! Set of callbacks that can be installed by extensions
	std::vector<std::shared_ptr<ExtensionCallback>> extension_callbacks;
};

ExtensionCallbackManager &ExtensionCallbackManager::Get(ClientContext &context) {
	return DBConfig::GetConfig(context).GetCallbackManager();
}

const ExtensionCallbackManager &ExtensionCallbackManager::Get(const ClientContext &context) {
	return DBConfig::GetConfig(context).GetCallbackManager();
}

ExtensionCallbackManager &ExtensionCallbackManager::Get(DatabaseInstance &db) {
	return DBConfig::GetConfig(db).GetCallbackManager();
}

ExtensionCallbackManager::ExtensionCallbackManager() {
	registry_versions.push_back(std::make_unique<ExtensionCallbackRegistry>());
	callback_registry.store(registry_versions.back().get(), std::memory_order_release);
}

ExtensionCallbackRegistry &ExtensionCallbackManager::NextVersion() {
	registry_versions.push_back(std::make_unique<ExtensionCallbackRegistry>(Current()));
	return *registry_versions.back();
}

void ExtensionCallbackManager::Publish(ExtensionCallbackRegistry &registry) {
	callback_registry.store(&registry, std::memory_order_release);
}

const ExtensionCallbackRegistry &ExtensionCallbackManager::Current() const {
	return *callback_registry.load(std::memory_order_acquire);
}
ExtensionCallbackManager::~ExtensionCallbackManager() {
}

void ExtensionCallbackManager::Register(std::shared_ptr<ExtensionCallback> extension) {
	absl::MutexLock guard(registry_lock);
	auto &new_registry = NextVersion();
	new_registry.extension_callbacks.push_back(std::move(extension));
	Publish(new_registry);
}

template <class T>
ExtensionCallbackIteratorHelper<T>::ExtensionCallbackIteratorHelper(const std::vector<T> &vec) : vec(vec) {
}

template <class T>
ExtensionCallbackIteratorHelper<T>::~ExtensionCallbackIteratorHelper() {
}

ExtensionCallbackIteratorHelper<std::shared_ptr<ExtensionCallback>> ExtensionCallbackManager::ExtensionCallbacks() const {
	return ExtensionCallbackIteratorHelper<std::shared_ptr<ExtensionCallback>>(Current().extension_callbacks);
}

void ExtensionCallback::Register(DBConfig &config, std::shared_ptr<ExtensionCallback> extension) {
	config.GetCallbackManager().Register(std::move(extension));
}

template class ExtensionCallbackIteratorHelper<std::shared_ptr<ExtensionCallback>>;

} // namespace duckdb
