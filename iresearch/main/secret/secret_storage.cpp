#include "iresearch/common/common.hpp"
#include "iresearch/common/multi_file/multi_file_list.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/local_file_system.hpp"
#include "iresearch/main/database_file_opener.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/common/serializer/binary_serializer.hpp"
#include "iresearch/common/serializer/buffered_file_reader.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/types/uuid.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/main/secret/secret_storage.hpp"
#include "iresearch/main/secret/secret_manager.hpp"
#include "iresearch/parser/parsed_data/create_secret_info.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/catalog/catalog_transaction.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_context_state.hpp"
#include "iresearch/main/secret/secret.hpp"
#include "iresearch/transaction/meta_transaction.hpp"

namespace duckdb {

TransactionSecretStorage::TransactionSecretStorage(const std::string &name_p)
    : SecretStorage(name_p, TRANSACTION_STORAGE_OFFSET) {
}

TransactionSecretStorage::~TransactionSecretStorage() = default;

std::unique_ptr<SecretEntry> TransactionSecretStorage::StoreSecret(std::unique_ptr<const BaseSecret> secret,
                                                              OnCreateConflict on_conflict,
                                                              optional_ptr<CatalogTransaction> transaction) {
	absl::MutexLock guard(lock);
	auto entry = secrets.find(secret->GetName());
	if (entry != secrets.end()) {
		switch (on_conflict) {
		case OnCreateConflict::ERROR_ON_CONFLICT:
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
			                ERR_MSG("Transaction secret with name ", SQLQuotedIdentifier::ToString(secret->GetName()),
			                        " already exists!"));
		case OnCreateConflict::IGNORE_ON_CONFLICT:
			return nullptr;
		case OnCreateConflict::REPLACE_ON_CONFLICT:
			secrets.erase(entry);
			break;
		default:
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unsupported conflict mode for transaction secret"));
		}
	}

	auto result = std::make_unique<SecretEntry>(std::move(secret));
	result->persist_type = SecretPersistType::TRANSACTION;
	result->storage_mode = storage_name;
	auto secret_name = result->secret->GetName();
	secrets.emplace(secret_name, std::make_unique<SecretEntry>(*result));
	return result;
}

std::vector<SecretEntry> TransactionSecretStorage::AllSecrets(optional_ptr<CatalogTransaction> transaction) {
	absl::MutexLock guard(lock);
	std::vector<SecretEntry> result;
	for (auto &entry : secrets) {
		result.emplace_back(*entry.second);
	}
	return result;
}

void TransactionSecretStorage::DropSecretByName(const Identifier &name, OnEntryNotFound on_entry_not_found,
                                                optional_ptr<CatalogTransaction> transaction) {
	absl::MutexLock guard(lock);
	auto entry = secrets.find(name);
	if (entry == secrets.end()) {
		if (on_entry_not_found == OnEntryNotFound::THROW_EXCEPTION) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
			                ERR_MSG("Failed to remove non-existent transaction secret ", SQLQuotedIdentifier::ToString(name)));
		}
		return;
	}
	secrets.erase(entry);
}

SecretMatch TransactionSecretStorage::LookupSecret(const std::string &path, const std::string &type,
                                                   optional_ptr<CatalogTransaction> transaction) {
	absl::MutexLock guard(lock);
	auto best_match = SecretMatch();
	for (auto &entry : secrets) {
		if (entry.second->secret->GetType() == type) {
			best_match = SelectBestMatch(*entry.second, path, tie_break_offset, best_match);
		}
	}
	return best_match;
}

std::unique_ptr<SecretEntry> TransactionSecretStorage::GetSecretByName(const std::string &name,
                                                                  optional_ptr<CatalogTransaction> transaction) {
	absl::MutexLock guard(lock);
	auto entry = secrets.find(name);
	if (entry == secrets.end()) {
		return nullptr;
	}
	return std::make_unique<SecretEntry>(*entry->second);
}

SecretMatch SecretStorage::SelectBestMatch(SecretEntry &secret_entry, const std::string &path, int64_t offset,
                                           SecretMatch &current_best) {
	// Get secret match score
	auto match_score = secret_entry.secret->MatchScore(path);

	// On no match
	if (match_score == NumericLimits<int64_t>::Minimum()) {
		return current_best;
	}

	// The number of characters that match, where 0 means matching the catchall of "*"
	D_ASSERT(match_score >= 0);

	// Apply storage tie-break offset
	match_score = 100 * match_score - offset;

	// Choose the best matching score, tie-breaking on secret name when necessary
	if (match_score > current_best.score) {
		return SecretMatch(secret_entry, match_score);
	} else if (match_score == current_best.score &&
	           secret_entry.secret->GetName() < current_best.GetSecret().GetName()) {
		return SecretMatch(secret_entry, match_score);
	} else {
		return current_best;
	}
}

//===--------------------------------------------------------------------===//
// ConnectionSecretStorage
//===--------------------------------------------------------------------===//
namespace {

constexpr const char *CONNECTION_SECRET_STATE_KEY = "connection_secret_storage";

//! Per-connection secret container. Lives on the ClientContext's RegisteredStateManager, so it is destroyed exactly
//! when the connection (its ClientContext) goes away - giving automatic, crash-robust cleanup with no cooperation.
//! The container is private to a single connection, and a connection runs one transaction at a time, so there is
//! never a second snapshot to serve.
//! All that is needed is undo - the pre-image of every secret the active transaction touched, replayed if it aborts.
struct ConnectionSecretState : public ClientContextState {
	absl::Mutex lock;
	//! The secrets of this connection: the last committed state, plus the changes of the active transaction
	identifier_map_t<std::unique_ptr<SecretEntry>> secrets;

	//! Records the pre-image of `name` before the active transaction modifies it, so that a rollback can restore it.
	//! Only the first change per name is recorded, making the undo replay order-independent.
	void StageChange(MetaTransaction &transaction, const Identifier &name) {
		if (undo_transaction_id != transaction.global_transaction_id) {
			// First change of a new transaction: any leftover pre-images belong to a transaction that already ended
			undo_log.clear();
			undo_transaction_id = transaction.global_transaction_id;
		}
		if (undo_log.find(name) != undo_log.end()) {
			return;
		}
		auto entry = secrets.find(name);
		auto pre_image = entry == secrets.end() ? nullptr : std::make_unique<SecretEntry>(*entry->second);
		undo_log.emplace(name, std::move(pre_image));
	}

	void TransactionCommit(MetaTransaction &transaction, ClientContext &context) override {
		absl::MutexLock guard(lock);
		undo_log.clear();
	}

	void TransactionRollback(MetaTransaction &transaction, ClientContext &context) override {
		absl::MutexLock guard(lock);
		for (auto &entry : undo_log) {
			if (entry.second) {
				secrets[entry.first] = std::move(entry.second);
			} else {
				// The secret did not exist before the transaction
				secrets.erase(entry.first);
			}
		}
		undo_log.clear();
	}

private:
	//! Pre-images of the secrets modified by the active transaction, a null entry meaning "did not exist"
	identifier_map_t<std::unique_ptr<SecretEntry>> undo_log;
	//! The transaction the pre-images belong to
	transaction_t undo_transaction_id = 0;
};

//! Fetch the calling connection's secret container. With create=false returns nullptr when there is no context or no
//! container yet; with create=true it allocates the container on the context (used by StoreSecret).
optional_ptr<ConnectionSecretState> GetConnectionState(optional_ptr<CatalogTransaction> transaction, bool create) {
	if (!transaction || !transaction->HasContext()) {
		return nullptr;
	}
	auto &context = transaction->GetContext();
	if (create) {
		return context.registered_state->GetOrCreate<ConnectionSecretState>(CONNECTION_SECRET_STATE_KEY).get();
	}
	return context.registered_state->Get<ConnectionSecretState>(CONNECTION_SECRET_STATE_KEY).get();
}

} // namespace

std::unique_ptr<SecretEntry> ConnectionSecretStorage::StoreSecret(std::unique_ptr<const BaseSecret> secret,
                                                             OnCreateConflict on_conflict,
                                                             optional_ptr<CatalogTransaction> transaction) {
	auto state = GetConnectionState(transaction, true);
	if (!state) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Cannot create a connection-scoped secret without an active client context"));
	}
	absl::MutexLock guard(state->lock);
	// Copy the name: we std::move(secret) below, after which a reference into it would dangle and the entry would be
	// inserted under a garbage key (breaking later name-keyed lookups like DROP / GetSecretByName).
	auto name = secret->GetName();

	auto existing = state->secrets.find(name);
	if (existing != state->secrets.end()) {
		switch (on_conflict) {
		case OnCreateConflict::ERROR_ON_CONFLICT:
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
			                ERR_MSG("Connection secret with name '", name.GetIdentifierName(), "' already exists"));
		case OnCreateConflict::IGNORE_ON_CONFLICT:
			return nullptr;
		default: // REPLACE_ON_CONFLICT
			break;
		}
	}

	auto entry = std::make_unique<SecretEntry>(std::move(secret));
	entry->persist_type = SecretPersistType::TEMPORARY;
	entry->storage_mode = storage_name;
	auto result = std::make_unique<SecretEntry>(*entry);
	state->StageChange(MetaTransaction::Get(transaction->GetContext()), name);
	state->secrets[name] = std::move(entry);
	return result;
}

SecretMatch ConnectionSecretStorage::LookupSecret(const std::string &path, const std::string &type,
                                                  optional_ptr<CatalogTransaction> transaction) {
	auto state = GetConnectionState(transaction, false);
	if (!state) {
		// No connection context (or nothing stored yet) - decline, so the global storages serve this lookup.
		return SecretMatch();
	}
	absl::MutexLock guard(state->lock);
	auto best_match = SecretMatch();
	for (auto &entry : state->secrets) {
		if (entry.second->secret->GetType() == type) {
			best_match = SelectBestMatch(*entry.second, path, tie_break_offset, best_match);
		}
	}
	return best_match;
}

std::unique_ptr<SecretEntry> ConnectionSecretStorage::GetSecretByName(const std::string &name,
                                                                 optional_ptr<CatalogTransaction> transaction) {
	auto state = GetConnectionState(transaction, false);
	if (!state) {
		return nullptr;
	}
	absl::MutexLock guard(state->lock);
	auto entry = state->secrets.find(name);
	if (entry == state->secrets.end()) {
		return nullptr;
	}
	return std::make_unique<SecretEntry>(*entry->second);
}

void ConnectionSecretStorage::DropSecretByName(const Identifier &name, OnEntryNotFound on_entry_not_found,
                                               optional_ptr<CatalogTransaction> transaction) {
	auto state = GetConnectionState(transaction, false);
	idx_t erased = 0;
	if (state) {
		absl::MutexLock guard(state->lock);
		if (state->secrets.find(name) != state->secrets.end()) {
			state->StageChange(MetaTransaction::Get(transaction->GetContext()), name);
			erased = state->secrets.erase(name);
		}
	}
	if (erased == 0 && on_entry_not_found == OnEntryNotFound::THROW_EXCEPTION) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
		                ERR_MSG("Connection secret with name '", name.GetIdentifierName(), "' not found"));
	}
}

std::vector<SecretEntry> ConnectionSecretStorage::AllSecrets(optional_ptr<CatalogTransaction> transaction) {
	std::vector<SecretEntry> result;
	auto state = GetConnectionState(transaction, false);
	if (!state) {
		return result;
	}
	absl::MutexLock guard(state->lock);
	for (auto &entry : state->secrets) {
		result.push_back(*entry.second);
	}
	return result;
}

} // namespace duckdb
