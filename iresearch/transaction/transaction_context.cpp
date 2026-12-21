#include "iresearch/transaction/transaction_context.hpp"
#include "iresearch/logging/log_manager.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/transaction/meta_transaction.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/database_manager.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

TransactionContext::TransactionContext(ClientContext &context)
    : context(context), auto_commit(true), invalidation_policy(TransactionInvalidationPolicy::STANDARD_POLICY),
      auto_rollback(false), current_transaction(nullptr) {
}

TransactionContext::~TransactionContext() {
	if (current_transaction) {
		try {
			Rollback(nullptr);
		} catch (std::exception &ex) {
			ErrorData data(ex);
			try {
				DUCKDB_LOG_ERROR(context,
				                 absl::StrCat("TransactionContext::~TransactionContext()\t\t", data.Message()));
			} catch (...) { // NOLINT
			}
		} catch (...) { // NOLINT
		}
	}
}

void TransactionContext::BeginTransaction() {
	if (current_transaction) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_ACTIVE_SQL_TRANSACTION),
		                ERR_MSG("cannot start a transaction within a transaction"));
	}
	auto start_timestamp = Timestamp::GetCurrentTimestamp();
	auto global_transaction_id = context.db->GetDatabaseManager().GetNewTransactionNumber();
	current_transaction = std::make_unique<MetaTransaction>(context, start_timestamp, global_transaction_id);

	// Notify any registered state of transaction begin
	for (auto &state : context.registered_state->States()) {
		state->TransactionBegin(*current_transaction, context);
	}
}

void TransactionContext::SetInvalidationPolicy(TransactionInvalidationPolicy new_invalidation_policy) {
	if (new_invalidation_policy == TransactionInvalidationPolicy::STANDARD_POLICY) {
		// if no policy is specified explicitly use the default one from the settings
		new_invalidation_policy = Settings::Get<DefaultTransactionInvalidationPolicySetting>(context);
	}
	invalidation_policy = new_invalidation_policy;
}

void TransactionContext::Commit() {
	if (!current_transaction) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NO_ACTIVE_SQL_TRANSACTION), ERR_MSG("failed to commit: no transaction active"));
	}
	autocheckpoint_error = ErrorData();
	ErrorData precommit_error;
	std::exception_ptr precommit_exception;
	try {
		context.OnTransactionPreCommit(*current_transaction);
	} catch (std::exception &ex) {
		precommit_error = ErrorData(ex);
		precommit_exception = std::current_exception();
	}
	auto transaction = std::move(current_transaction);
	ClearTransaction();
	if (precommit_exception) {
		// The commit never ran, so the rollback is ours to drive. It mirrors
		// Rollback(): finalize only once the rollback succeeded, and rethrow the
		// hook's own exception so the refusal keeps the caller's error class.
		auto rolled_back = false;
		try {
			transaction->Rollback();
			rolled_back = true;
		} catch (...) { // NOLINT: the refusal is the error worth reporting
		}
		for (auto const &s : context.registered_state->States()) {
			s->TransactionRollback(*transaction, context, precommit_error);
		}
		context.OnTransactionRollback(*transaction);

		// match Rollback behaviour - Finalize only successful rollback.
		if (rolled_back) {
			try {
				transaction->Finalize();
			} catch (...) { // NOLINT: the refusal is the error worth reporting
			}
		}
		std::rethrow_exception(precommit_exception);
	}
	auto error = transaction->Commit();
	// Notify any registered state of transaction commit
	if (error.HasError()) {
		for (auto const &s : context.registered_state->States()) {
			s->TransactionRollback(*transaction, context, error);
		}
		context.OnTransactionRollback(*transaction);
		if (Exception::InvalidatesDatabase(error.Type()) || error.Type() == ExceptionType::INTERNAL) {
			// throw fatal / internal exceptions directly
			error.Throw();
		}
		if (error.Type() == ExceptionType::INVALID) {
			error.Throw();
		}
		throw TransactionException("Failed to commit: %s", error.RawMessage());
	}
	for (auto &state : context.registered_state->States()) {
		state->TransactionCommit(*transaction, context);
	}
	context.OnTransactionCommit(*transaction);
	transaction->Finalize();
	if (autocheckpoint_error.HasError()) {
		auto err = std::move(autocheckpoint_error);
		autocheckpoint_error = ErrorData();
		err.Throw();
	}
}

void TransactionContext::SetAutoCommit(bool value) {
	auto_commit = value;
	if (!auto_commit && !current_transaction) {
		BeginTransaction();
	}
}

void TransactionContext::SetIsolationLevel(TransactionIsolationLevel new_isolation_level) {
	context.ValidateIsolationLevel(new_isolation_level);
	isolation_level = new_isolation_level;
}

void TransactionContext::SetReadOnly() {
	current_transaction->SetReadOnly();
}

void TransactionContext::Rollback(optional_ptr<ErrorData> error) {
	if (!current_transaction) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NO_ACTIVE_SQL_TRANSACTION),
		                ERR_MSG("failed to rollback: no transaction active"));
	}
	context.OnTransactionPreRollback(*current_transaction);
	auto transaction = std::move(current_transaction);
	ClearTransaction();
	context.client_data->profiler->Reset();

	ErrorData rollback_error;
	try {
		transaction->Rollback();
	} catch (std::exception &ex) {
		rollback_error = ErrorData(ex);
	}
	// Notify any registered state of transaction rollback
	for (auto const &s : context.registered_state->States()) {
		s->TransactionRollback(*transaction, context, error);
	}
	context.OnTransactionRollback(*transaction);
	if (rollback_error.HasError()) {
		rollback_error.Throw();
	}
	transaction->Finalize();
}

void TransactionContext::ClearTransaction() {
	SetAutoCommit(true);
	isolation_level = Settings::Get<DefaultTransactionIsolationSetting>(context);
	current_transaction = nullptr;
}

idx_t TransactionContext::GetActiveQuery() {
	if (!current_transaction) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("GetActiveQuery called without active transaction"));
	}
	return current_transaction->GetActiveQuery();
}

void TransactionContext::ResetActiveQuery() {
	if (current_transaction) {
		SetActiveQuery(MAXIMUM_QUERY_ID);
	}
}

void TransactionContext::SetActiveQuery(transaction_t query_number) {
	if (!current_transaction) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("SetActiveQuery called without active transaction"));
	}
	current_transaction->SetActiveQuery(query_number);
}

} // namespace duckdb
