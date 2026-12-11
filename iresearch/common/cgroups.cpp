#include "iresearch/common/cgroups.hpp"

#include "iresearch/common/string_util.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/common/types/cast_helpers.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/printer.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <fast_float/fast_float.h>

#include <stdexcept>

namespace duckdb {

#if defined(__linux__) && !defined(DUCKDB_WASM)

namespace {

static constexpr string CGROUP_PATH = "/proc/self/cgroup";
static constexpr const int64_t DEFAULT_CGROUP_FILE_BUFFER_SIZE = 1024;

static bool Readable(FileSystem &fs, const string &path) {
	return fs.TryFileExists(path) == FileExistence::EXISTS;
}

static bool ParseInt64(std::string_view &text, int64_t &value) {
	text = absl::StripLeadingAsciiWhitespace(text);
	auto [end, ec] = fast_float::from_chars(text.data(), text.data() + text.size(), value);
	text.remove_prefix(static_cast<size_t>(end - text.data()));
	return ec == std::errc{};
}

struct CGroupEntry {
public:
	CGroupEntry(idx_t hierarchy_id, vector<string> &&controller_list, std::string_view cgroup_path)
	    : hierarchy_id(hierarchy_id), controller_list(std::move(controller_list)), cgroup_path(cgroup_path) {
	}

public:
	bool IsRoot() const {
		if (hierarchy_id != 0) {
			return false;
		}
		if (controller_list.size() != 1) {
			return false;
		}
		return controller_list[0].empty();
	}

public:
	idx_t hierarchy_id;
	vector<string> controller_list;
	string cgroup_path;
};

static vector<CGroupEntry> ParseGroupEntries(FileSystem &fs) {
	vector<CGroupEntry> result;
	if (!Readable(fs, CGROUP_PATH)) {
		return result;
	}

	auto handle = fs.OpenFile(CGROUP_PATH, FileFlags::FILE_FLAGS_READ);

	char buffer[DEFAULT_CGROUP_FILE_BUFFER_SIZE];
	int64_t bytes_read;
	string cgroup_file_content;
	do {
		bytes_read = fs.Read(*handle, buffer, DEFAULT_CGROUP_FILE_BUFFER_SIZE - 1);
		buffer[bytes_read] = '\0';
		cgroup_file_content += buffer;
	} while (bytes_read >= DEFAULT_CGROUP_FILE_BUFFER_SIZE - 1);

	for (std::string_view line : absl::StrSplit(cgroup_file_content, '\n', absl::SkipEmpty())) {
		//! NOTE: this can not use StringUtil::Split, as it counts '::' as a single delimiter
		vector<std::string_view> parts = absl::StrSplit(line, absl::MaxSplits(':', 2));
		if (parts.size() < 3 || parts[2].empty()) {
			//! cgroup entries are in this format:
			// hierarchy-ID:controller-list:cgroup-path
			break;
		}
		int hierarchy_id;
		auto [hierarchy_end, hierarchy_ec] =
		    fast_float::from_chars(parts[0].data(), parts[0].data() + parts[0].size(), hierarchy_id);
		if (hierarchy_ec == std::errc::invalid_argument) {
			throw std::invalid_argument("stoi");
		}
		if (hierarchy_ec == std::errc::result_out_of_range) {
			throw std::out_of_range("stoi");
		}
		vector<string> controller_list = absl::StrSplit(parts[1], ',');
		result.emplace_back(hierarchy_id, std::move(controller_list),
		                    parts[2] == "/" ? std::string_view {} : parts[2]);
	}
	return result;
}

static optional_idx GetCPUCountV2(std::string_view cgroup_path, FileSystem &fs) {
	auto cpu_max = absl::StrCat("/sys/fs/cgroup", cgroup_path, "/cpu.max");

	//! See https://docs.kernel.org/scheduler/sched-bwc.html
	//! run-time replenished within a period (in microseconds)
	int64_t quota;
	//! the length of a period (in microseconds)
	int64_t period;

	if (!Readable(fs, cpu_max)) {
		return optional_idx();
	}

	// cgroup v2
	char byte_buffer[1000];
	auto handle = fs.OpenFile(cpu_max, FileFlags::FILE_FLAGS_READ);
	int64_t read_bytes = fs.Read(*handle, (void *)byte_buffer, 999);
	std::string_view text {byte_buffer, static_cast<size_t>(read_bytes)};
	if (!ParseInt64(text, quota) || !ParseInt64(text, period)) {
		return optional_idx();
	}

	if (quota > 0 && period > 0) {
		return idx_t(std::ceil((double)quota / (double)period));
	}
	return optional_idx();
}

static optional_idx GetCPUCountV1(std::string_view cgroup_path, FileSystem &fs) {
	auto cfs_quota = absl::StrCat("/sys/fs/cgroup/cpu", cgroup_path, "/cpu.cfs_quota_us");
	auto cfs_period = absl::StrCat("/sys/fs/cgroup/cpu", cgroup_path, "/cpu.cfs_period_us");

	if (!Readable(fs, cfs_quota) || !Readable(fs, cfs_period)) {
		return optional_idx();
	}

	//! See https://docs.kernel.org/scheduler/sched-bwc.html
	//! run-time replenished within a period (in microseconds)
	int64_t quota;
	//! the length of a period (in microseconds)
	int64_t period;

	// cgroup v1
	char byte_buffer[1000];
	{
		auto handle = fs.OpenFile(cfs_quota, FileFlags::FILE_FLAGS_READ);
		int64_t read_bytes = fs.Read(*handle, (void *)byte_buffer, 999);
		std::string_view text {byte_buffer, static_cast<size_t>(read_bytes)};
		if (!ParseInt64(text, quota)) {
			return optional_idx();
		}
	}
	{
		auto handle = fs.OpenFile(cfs_period, FileFlags::FILE_FLAGS_READ);
		int64_t read_bytes = fs.Read(*handle, (void *)byte_buffer, 999);
		std::string_view text {byte_buffer, static_cast<size_t>(read_bytes)};
		if (!ParseInt64(text, period)) {
			return optional_idx();
		}
	}

	if (quota > 0 && period > 0) {
		return idx_t(std::ceil((double)quota / (double)period));
	}
	return optional_idx();
}

static optional_idx ReadMemoryLimit(FileSystem &fs, const string &file_path) {
	if (!Readable(fs, file_path)) {
		return optional_idx();
	}

	auto handle = fs.OpenFile(file_path, FileFlags::FILE_FLAGS_READ);
	char buffer[100];
	auto bytes_read = fs.Read(*handle, buffer, 99);
	buffer[bytes_read] = '\0';

	auto contents = string_t(buffer);
	idx_t value;
	if (TryCast::Operation<string_t, idx_t>(contents, value)) {
		return optional_idx(value);
	}
	return optional_idx();
}

} // namespace

optional_idx CGroups::GetMemoryLimit(FileSystem &fs) {
	optional_idx root_entry;
	optional_idx memory_entry;

	auto cgroup_entries = ParseGroupEntries(fs);
	for (idx_t i = 0; i < cgroup_entries.size(); i++) {
		auto &entry = cgroup_entries[i];
		auto &controller_list = entry.controller_list;
		if (entry.IsRoot()) {
			root_entry = i;
			continue;
		}
		for (auto &controller : controller_list) {
			if (controller == "memory") {
				memory_entry = i;
				break;
			}
		}
	}

	// TODO: we currently fall back to the root directory, because in virtual environments
	// the cgroups are often mapped to the root directory.
	// To properly handle this, we should parse and use the mapping in `/proc/self/mountinfo`
	if (memory_entry.IsValid()) {
		auto &entry = cgroup_entries[memory_entry.GetIndex()];
		auto memory_limit =
		    ReadMemoryLimit(fs, absl::StrCat("/sys/fs/cgroup/memory", entry.cgroup_path, "/memory.limit_in_bytes"));
		if (memory_limit.IsValid()) {
			return memory_limit;
		}
		//! try falling back to the root directory
		memory_limit = ReadMemoryLimit(fs, "/sys/fs/cgroup/memory/memory.limit_in_bytes");
		if (memory_limit.IsValid()) {
			return memory_limit;
		}
	}
	if (root_entry.IsValid()) {
		auto &entry = cgroup_entries[root_entry.GetIndex()];
		auto memory_limit = ReadMemoryLimit(fs, absl::StrCat("/sys/fs/cgroup", entry.cgroup_path, "/memory.max"));
		if (memory_limit.IsValid()) {
			return memory_limit;
		}
		//! try falling back to the root directory
		memory_limit = ReadMemoryLimit(fs, "/sys/fs/cgroup/memory.max");
		if (memory_limit.IsValid()) {
			return memory_limit;
		}
	}
	return optional_idx();
}

idx_t CGroups::GetCPULimit(FileSystem &fs, idx_t physical_cores) {
	optional_idx root_entry;
	optional_idx cpu_entry;

	auto cgroup_entries = ParseGroupEntries(fs);
	for (idx_t i = 0; i < cgroup_entries.size(); i++) {
		auto &entry = cgroup_entries[i];
		auto &controller_list = entry.controller_list;
		if (entry.IsRoot()) {
			root_entry = i;
			continue;
		}
		for (auto &controller : controller_list) {
			if (controller == "cpu") {
				cpu_entry = i;
				break;
			}
		}
	}

	// TODO: we currently fall back to the root directory, because in virtual environments
	// the cgroups are often mapped to the root directory.
	// To properly handle this, we should parse and use the mapping in `/proc/self/mountinfo`
	if (cpu_entry.IsValid()) {
		auto &entry = cgroup_entries[cpu_entry.GetIndex()];
		auto res = GetCPUCountV1(entry.cgroup_path, fs);
		if (res.IsValid()) {
			return res.GetIndex();
		}
		//! try falling back to the root directory
		res = GetCPUCountV1("", fs);
		if (res.IsValid()) {
			return res.GetIndex();
		}
	}
	if (root_entry.IsValid()) {
		auto &entry = cgroup_entries[root_entry.GetIndex()];
		auto res = GetCPUCountV2(entry.cgroup_path, fs);
		if (res.IsValid()) {
			return res.GetIndex();
		}
		//! try falling back to the root directory
		res = GetCPUCountV2("", fs);
		if (res.IsValid()) {
			return res.GetIndex();
		}
	}
	return physical_cores;
}

#else

optional_idx CGroups::GetMemoryLimit(FileSystem &fs) {
	return optional_idx();
}

idx_t CGroups::GetCPULimit(FileSystem &fs, idx_t physical_cores) {
	return physical_cores;
}

#endif

} // namespace duckdb
