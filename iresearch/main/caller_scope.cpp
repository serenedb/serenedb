#include "iresearch/main/caller_scope.hpp"

#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/task_scheduler_token.hpp"

namespace duckdb {

CallerScope::CallerScope(ClientContext &context_p, const ClientContext &caller)
    : context(context_p), account(caller.GetSchedulerAccount()) {
	context.caller = caller;
	context.query_deadline = caller.query_deadline;
	account->interrupts.Listen(*this);
}

CallerScope::~CallerScope() {
	account->interrupts.Unlisten(*this);
	context.caller = nullptr;
	context.query_deadline.SetInvalid();
	context.ClearInterrupt();
}

void CallerScope::Interrupted() noexcept {
	context.Interrupt();
}

} // namespace duckdb
