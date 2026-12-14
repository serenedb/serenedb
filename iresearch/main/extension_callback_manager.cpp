#include "iresearch/main/extension_callback_manager.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/optimizer/optimizer_extension.hpp"
#include "iresearch/planner/operator_extension.hpp"
#include "iresearch/planner/planner_extension.hpp"
#include "iresearch/storage/storage_extension.hpp"
#include "iresearch/planner/extension_callback.hpp"
#include "iresearch/main/profiler_extension.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/database.hpp"

#include <absl/strings/ascii.h>

namespace duckdb {

struct ExtensionCallbackRegistry {
	//! Extensions made to the planner
	std::vector<PlannerExtension> planner_extensions;
	//! Extensions made to the optimizer
	std::vector<OptimizerExtension> optimizer_extensions;
	//! Extensions made to binder
	std::vector<std::shared_ptr<OperatorExtension>> operator_extensions;
	//! Extensions made to storage
	case_insensitive_map_t<std::shared_ptr<StorageExtension>> storage_extensions;
	//! Set of callbacks that can be installed by extensions
	std::vector<std::shared_ptr<ExtensionCallback>> extension_callbacks;
	//! Pluggable profiler / EXPLAIN tree renderers, keyed by format name
	case_insensitive_map_t<std::shared_ptr<ProfilerExtension>> profiler_extensions;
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

void ExtensionCallbackManager::AddExtensionSchema(const Identifier &schema) {
	extension_schemas.push_back(schema.GetIdentifierName());
}

std::vector<std::string> ExtensionCallbackManager::GetExtensionSchemas() const {
	return extension_schemas;
}

void ExtensionCallbackManager::Register(PlannerExtension extension) {
	absl::MutexLock guard(registry_lock);
	auto &new_registry = NextVersion();
	new_registry.planner_extensions.push_back(std::move(extension));
	Publish(new_registry);
}

void ExtensionCallbackManager::Register(OptimizerExtension extension) {
	absl::MutexLock guard(registry_lock);
	auto &new_registry = NextVersion();
	new_registry.optimizer_extensions.push_back(std::move(extension));
	Publish(new_registry);
}

void ExtensionCallbackManager::Register(std::shared_ptr<OperatorExtension> extension) {
	absl::MutexLock guard(registry_lock);
	auto &new_registry = NextVersion();
	new_registry.operator_extensions.push_back(std::move(extension));
	Publish(new_registry);
}

void ExtensionCallbackManager::Register(const std::string &name, std::shared_ptr<StorageExtension> extension) {
	absl::MutexLock guard(registry_lock);
	auto &new_registry = NextVersion();
	new_registry.storage_extensions[name] = std::move(extension);
	Publish(new_registry);
}

void ExtensionCallbackManager::Register(std::shared_ptr<ExtensionCallback> extension) {
	absl::MutexLock guard(registry_lock);
	auto &new_registry = NextVersion();
	new_registry.extension_callbacks.push_back(std::move(extension));
	Publish(new_registry);
}

void ExtensionCallbackManager::Register(const std::string &name, std::shared_ptr<ProfilerExtension> extension) {
	absl::MutexLock guard(registry_lock);
	auto &new_registry = NextVersion();
	new_registry.profiler_extensions[name] = std::move(extension);
	Publish(new_registry);
}

template <class T>
ExtensionCallbackIteratorHelper<T>::ExtensionCallbackIteratorHelper(const std::vector<T> &vec) : vec(vec) {
}

template <class T>
ExtensionCallbackIteratorHelper<T>::~ExtensionCallbackIteratorHelper() {
}

ExtensionCallbackIteratorHelper<std::shared_ptr<OperatorExtension>> ExtensionCallbackManager::OperatorExtensions() const {
	return ExtensionCallbackIteratorHelper<std::shared_ptr<OperatorExtension>>(Current().operator_extensions);
}

ExtensionCallbackIteratorHelper<OptimizerExtension> ExtensionCallbackManager::OptimizerExtensions() const {
	return ExtensionCallbackIteratorHelper<OptimizerExtension>(Current().optimizer_extensions);
}

ExtensionCallbackIteratorHelper<PlannerExtension> ExtensionCallbackManager::PlannerExtensions() const {
	return ExtensionCallbackIteratorHelper<PlannerExtension>(Current().planner_extensions);
}

ExtensionCallbackIteratorHelper<std::shared_ptr<ExtensionCallback>> ExtensionCallbackManager::ExtensionCallbacks() const {
	return ExtensionCallbackIteratorHelper<std::shared_ptr<ExtensionCallback>>(Current().extension_callbacks);
}

optional_ptr<StorageExtension> ExtensionCallbackManager::FindStorageExtension(const std::string &name) const {
	auto &registry = Current();
	auto entry = registry.storage_extensions.find(name);
	if (entry == registry.storage_extensions.end()) {
		return nullptr;
	}
	return entry->second.get();
}

optional_ptr<ProfilerExtension> ExtensionCallbackManager::FindProfilerExtension(const std::string &name) const {
	auto &registry = Current();
	auto entry = registry.profiler_extensions.find(name);
	if (entry == registry.profiler_extensions.end()) {
		return nullptr;
	}
	return entry->second.get();
}

void OptimizerExtension::Register(DBConfig &config, OptimizerExtension extension) {
	config.GetCallbackManager().Register(std::move(extension));
}

void PlannerExtension::Register(DBConfig &config, PlannerExtension extension) {
	config.GetCallbackManager().Register(std::move(extension));
}

void OperatorExtension::Register(DBConfig &config, std::shared_ptr<OperatorExtension> extension) {
	config.GetCallbackManager().Register(std::move(extension));
}

std::string StorageExtension::ApplyAlias(const std::string &type) {
	static constexpr std::pair<const char *, const char *> ALIASES[] = {
	    {"http", "httpfs"},
	    {"https", "httpfs"},
	    {"md", "motherduck"},
	    {"mysql", "mysql_scanner"},
	    {"odbc", "odbc_scanner"},
	    {"s3", "httpfs"},
	    {"postgres", "postgres_scanner"},
	    {"sqlite", "sqlite_scanner"},
	    {"sqlite3", "sqlite_scanner"},
	    {"uc_catalog", "unity_catalog"},
	};
	auto name = absl::AsciiStrToLower(type);
	for (auto &alias : ALIASES) {
		if (name == alias.first) {
			return alias.second;
		}
	}
	return name;
}

optional_ptr<StorageExtension> StorageExtension::Find(const DBConfig &config, const std::string &type) {
	return config.GetCallbackManager().FindStorageExtension(ApplyAlias(type));
}

void ExtensionCallback::Register(DBConfig &config, std::shared_ptr<ExtensionCallback> extension) {
	config.GetCallbackManager().Register(std::move(extension));
}

void StorageExtension::Register(DBConfig &config, const std::string &extension_name,
                                std::shared_ptr<StorageExtension> extension) {
	config.GetCallbackManager().Register(extension_name, std::move(extension));
}

void ProfilerExtension::Register(DBConfig &config, const std::string &format_name, std::shared_ptr<ProfilerExtension> extension) {
	config.GetCallbackManager().Register(format_name, std::move(extension));
}

optional_ptr<ProfilerExtension> ProfilerExtension::Find(const ClientContext &context, const std::string &format_name) {
	return ExtensionCallbackManager::Get(context).FindProfilerExtension(format_name);
}

template class ExtensionCallbackIteratorHelper<std::shared_ptr<ExtensionCallback>>;
template class ExtensionCallbackIteratorHelper<std::shared_ptr<OperatorExtension>>;
template class ExtensionCallbackIteratorHelper<OptimizerExtension>;
template class ExtensionCallbackIteratorHelper<PlannerExtension>;

} // namespace duckdb
