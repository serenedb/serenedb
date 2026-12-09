#include "iresearch/storage/checkpoint_manager.hpp"

#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/connection.hpp"
#include "iresearch/transaction/duck_transaction_manager.hpp"
#include "iresearch/transaction/duck_transaction.hpp"
#include "iresearch/transaction/transaction_manager.hpp"
#include "iresearch/transaction/meta_transaction.hpp"

namespace duckdb {

ActiveCheckpointWrapper::ActiveCheckpointWrapper(optional_ptr<ClientContext> context, AttachedDatabase &db_p,
                                                 DuckTransactionManager &transaction_manager_p)
    : db(db_p), transaction_manager(transaction_manager_p) {
	if (!context) {
		return;
	}
	checkpoint_connection = make_uniq<Connection>(db.GetDatabase());
	checkpoint_context = checkpoint_connection->context.get();
}

ActiveCheckpointWrapper::~ActiveCheckpointWrapper() {
	// This happens on failure before we commit the transaction.
	if (active) {
		transaction_manager.ResetActiveCheckpoint();
	}
	if (checkpoint_transaction) {
		transaction_manager.RollbackTransaction(*checkpoint_transaction);
		checkpoint_transaction = nullptr;
	}
	if (checkpoint_context) {
		checkpoint_context->transaction.ClearTransaction();
	}
}

void ActiveCheckpointWrapper::Begin(CheckpointOptions &options) {
	if (checkpoint_context) {
		// the start time of the checkpoint transaction defines the visibility for checkpointing
		checkpoint_context->transaction.BeginTransaction();
		checkpoint_context->transaction.SetReadOnly();
		auto &transaction = DuckTransaction::Get(*checkpoint_context, db);
		transaction.SetIsCheckpointTransaction();
		checkpoint_transaction = &transaction;
		// the checkpoint sees every commit before it started
		D_ASSERT(transaction.view.visibility_bound == VisibilityBound::Before(transaction.start_time));
		options.visibility_bound = transaction.view.visibility_bound;
	} else {
		options.visibility_bound = VisibilityBound::Through(transaction_manager.GetLastCommit());
	}
	options.checkpoint_id = transaction_manager.NextCheckpointId();
	transaction_manager.SetActiveCheckpoint(options.checkpoint_id.GetIndex());
	active = true;
}

void ActiveCheckpointWrapper::Commit() {
	transaction_manager.ResetActiveCheckpoint();
	active = false;
	if (!checkpoint_transaction) {
		return;
	}
	checkpoint_context->transaction.Commit();
	checkpoint_transaction = nullptr;
}

optional_ptr<ClientContext> ActiveCheckpointWrapper::GetCheckpointContext() const {
	return checkpoint_context;
}

} // namespace duckdb
