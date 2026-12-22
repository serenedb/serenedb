#include "iresearch/main/client_context_file_opener.hpp"
#include "iresearch/catalog/catalog_transaction.hpp"

#include "iresearch/main/database.hpp"
#include "iresearch/common/file_opener.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/logging/log_manager.hpp"

namespace duckdb {

SettingLookupResult ClientContextFileOpener::TryGetCurrentSetting(const Identifier &key, Value &result) {
	return context.TryGetFileSetting(key, result);
}

std::shared_ptr<Logger> ClientContextFileOpener::GetLogger(std::string_view log_type, LogLevel level) const {
	return context.logger->ShouldLog(log_type, level) ? context.logger
	                                                  : LogManager::Get(context).GlobalLoggerFor(log_type, level);
}

// LCOV_EXCL_START
SettingLookupResult ClientContextFileOpener::TryGetCurrentSetting(const Identifier &key, Value &result,
                                                                  FileOpenerInfo &) {
	return context.TryGetFileSetting(key, result);
}

optional_ptr<DatabaseInstance> ClientContextFileOpener::TryGetDatabase() {
	return context.db.get();
}

std::unique_ptr<CatalogTransaction> FileOpener::TryGetCatalogTransaction(optional_ptr<FileOpener> opener) {
	if (!opener) {
		return nullptr;
	}
	auto context = opener->TryGetClientContext();
	if (context) {
		return std::make_unique<CatalogTransaction>(CatalogTransaction::GetSystemCatalogTransaction(*context));
	}

	auto db = opener->TryGetDatabase();
	if (db) {
		return std::make_unique<CatalogTransaction>(CatalogTransaction::GetLatestCommittedTransaction(*db));
	}
	return nullptr;
}

optional_ptr<ClientContext> FileOpener::TryGetClientContext(optional_ptr<FileOpener> opener) {
	if (!opener) {
		return nullptr;
	}
	return opener->TryGetClientContext();
}

optional_ptr<DatabaseInstance> FileOpener::TryGetDatabase(optional_ptr<FileOpener> opener) {
	if (!opener) {
		return nullptr;
	}
	return opener->TryGetDatabase();
}

optional_ptr<SecretManager> FileOpener::TryGetSecretManager(optional_ptr<FileOpener> opener) {
	if (!opener) {
		return nullptr;
	}

	auto db = opener->TryGetDatabase();
	if (!db) {
		return nullptr;
	}

	return &db->GetSecretManager();
}

SettingLookupResult FileOpener::TryGetCurrentSetting(optional_ptr<FileOpener> opener, const Identifier &key,
                                                     Value &result) {
	if (!opener) {
		return SettingLookupResult();
	}
	return opener->TryGetCurrentSetting(key, result);
}

SettingLookupResult FileOpener::TryGetCurrentSetting(optional_ptr<FileOpener> opener, const Identifier &key,
                                                     Value &result, FileOpenerInfo &info) {
	if (!opener) {
		return SettingLookupResult();
	}
	return opener->TryGetCurrentSetting(key, result, info);
}

SettingLookupResult FileOpener::TryGetCurrentSetting(const Identifier &key, Value &result, FileOpenerInfo &info) {
	return TryGetCurrentSetting(key, result);
}
// LCOV_EXCL_STOP
} // namespace duckdb
