#include "iresearch/main/caller_scope.hpp"

#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/task_scheduler_token.hpp"

namespace duckdb {

CallerScope::CallerScope(ClientContext &context_p, const ClientContext &caller)
    : context(context_p), account(caller.GetSchedulerAccount()) {
	context.caller = caller;
	context.SetDeadline(caller.query_deadline);
	account->interrupts.Listen(*this);
}

CallerScope::~CallerScope() {
	account->interrupts.Unlisten(*this);
	context.caller = nullptr;
	context.SetDeadline(optional_idx());
	context.ClearInterrupt();
}

void CallerScope::Interrupted() noexcept {
	if (context.caller->IsInterrupted()) {
		context.Interrupt();
	}
}

} // namespace duckdb
