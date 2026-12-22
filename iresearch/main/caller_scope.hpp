//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/caller_scope.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <memory>

#include "iresearch/parallel/interrupt_listeners.hpp"

namespace duckdb {

class ClientContext;
class SchedulerAccount;

class CallerScope final : public InterruptListener {
public:
	CallerScope(ClientContext &context, const ClientContext &caller);
	~CallerScope();
	CallerScope(const CallerScope &) = delete;
	CallerScope &operator=(const CallerScope &) = delete;

	void Interrupted() noexcept final;

private:
	ClientContext &context;
	const std::shared_ptr<SchedulerAccount> account;
};

} // namespace duckdb
