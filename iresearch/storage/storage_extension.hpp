//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/storage_extension.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/types/value.hpp"

namespace duckdb {
struct AttachOptions;
class AttachedDatabase;
struct AttachInfo;
class Catalog;
class ClientContext;
struct DBConfig;
class TransactionManager;

//! The StorageExtensionInfo holds static information relevant to the storage extension
struct StorageExtensionInfo {
	virtual ~StorageExtensionInfo() {
	}
};

typedef std::unique_ptr<Catalog> (*attach_function_t)(optional_ptr<StorageExtensionInfo> storage_info,
                                                 ClientContext &context, AttachedDatabase &db, const std::string &name,
                                                 AttachInfo &info, AttachOptions &options);
typedef std::unique_ptr<TransactionManager> (*create_transaction_manager_t)(optional_ptr<StorageExtensionInfo> storage_info,
                                                                       AttachedDatabase &db, Catalog &catalog);

class StorageExtension {
public:
	attach_function_t attach;
	create_transaction_manager_t create_transaction_manager;

	//! Additional info passed to the various storage functions
	std::shared_ptr<StorageExtensionInfo> storage_info;
	std::vector<std::string> user_options;
	std::vector<std::string> password_options;
	case_insensitive_map_t<Value> user_forced_options;

	virtual ~StorageExtension() {
	}

	static std::string ApplyAlias(const std::string &type);
	static optional_ptr<StorageExtension> Find(const DBConfig &config, const std::string &type);
	static void Register(DBConfig &config, const std::string &extension_name, std::shared_ptr<StorageExtension> extension);
};

} // namespace duckdb
