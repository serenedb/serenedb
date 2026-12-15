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

std::shared_ptr<AzureHTTPState> AzureHTTPState::TryGetState(ClientContext &context) {
	return context.registered_state->GetOrCreate<AzureHTTPState>("azure_http_state");
}

std::shared_ptr<AzureHTTPState> AzureHTTPState::TryGetState(optional_ptr<FileOpener> opener) {
	auto client_context = FileOpener::TryGetClientContext(opener);
	if (client_context) {
		return TryGetState(*client_context);
	}
	return nullptr;
}

void AzureHTTPState::WriteProfilingInformation(std::string *out) {
	std::string read = absl::StrCat("in: ", StringUtil::BytesToHumanReadableString(total_bytes_received));
	std::string written = absl::StrCat("out: ", StringUtil::BytesToHumanReadableString(total_bytes_sent));
	std::string head = absl::StrCat("#HEAD: ", head_count.load());
	std::string get = absl::StrCat("#GET: ", get_count.load());
	std::string put = absl::StrCat("#PUT: ", put_count.load());
	std::string post = absl::StrCat("#POST: ", post_count.load());

	constexpr idx_t TOTAL_BOX_WIDTH = 39;
	const auto row = [](std::string_view text) { return QueryProfiler::DrawPadded(text, TOTAL_BOX_WIDTH - 4); };
	absl::StrAppend(out, "┌─────────────────────────────────────┐\n", "│┌───────────────────────────────────┐│\n",
	                "││", row("Azure HTTP Stats"), "││\n", "││                                   ││\n",
	                "││", row(read), "││\n", "││", row(written), "││\n", "││", row(head), "││\n",
	                "││", row(get), "││\n", "││", row(put), "││\n", "││", row(post), "││\n",
	                "│└───────────────────────────────────┘│\n", "└─────────────────────────────────────┘\n");
}

} // namespace duckdb
