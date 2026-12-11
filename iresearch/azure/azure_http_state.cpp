#include "iresearch/azure/azure_http_state.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/query_profiler.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

void AzureHTTPState::Reset() {
	head_count = 0;
	get_count = 0;
	put_count = 0;
	post_count = 0;
	total_bytes_received = 0;
	total_bytes_sent = 0;
}

shared_ptr<AzureHTTPState> AzureHTTPState::TryGetState(ClientContext &context) {
	return context.registered_state->GetOrCreate<AzureHTTPState>("azure_http_state");
}

shared_ptr<AzureHTTPState> AzureHTTPState::TryGetState(optional_ptr<FileOpener> opener) {
	auto client_context = FileOpener::TryGetClientContext(opener);
	if (client_context) {
		return TryGetState(*client_context);
	}
	return nullptr;
}

void AzureHTTPState::WriteProfilingInformation(std::ostream &ss) {
	string read = absl::StrCat("in: ", StringUtil::BytesToHumanReadableString(total_bytes_received));
	string written = absl::StrCat("out: ", StringUtil::BytesToHumanReadableString(total_bytes_sent));
	string head = absl::StrCat("#HEAD: ", head_count.load());
	string get = absl::StrCat("#GET: ", get_count.load());
	string put = absl::StrCat("#PUT: ", put_count.load());
	string post = absl::StrCat("#POST: ", post_count.load());

	constexpr idx_t TOTAL_BOX_WIDTH = 39;
	ss << "┌─────────────────────────────────────┐\n";
	ss << "│┌───────────────────────────────────┐│\n";
	ss << "││" << QueryProfiler::DrawPadded("Azure HTTP Stats", TOTAL_BOX_WIDTH - 4) << "││\n";
	ss << "││                                   ││\n";
	ss << "││" << QueryProfiler::DrawPadded(read, TOTAL_BOX_WIDTH - 4) << "││\n";
	ss << "││" << QueryProfiler::DrawPadded(written, TOTAL_BOX_WIDTH - 4) << "││\n";
	ss << "││" << QueryProfiler::DrawPadded(head, TOTAL_BOX_WIDTH - 4) << "││\n";
	ss << "││" << QueryProfiler::DrawPadded(get, TOTAL_BOX_WIDTH - 4) << "││\n";
	ss << "││" << QueryProfiler::DrawPadded(put, TOTAL_BOX_WIDTH - 4) << "││\n";
	ss << "││" << QueryProfiler::DrawPadded(post, TOTAL_BOX_WIDTH - 4) << "││\n";
	ss << "│└───────────────────────────────────┘│\n";
	ss << "└─────────────────────────────────────┘\n";
}

} // namespace duckdb
