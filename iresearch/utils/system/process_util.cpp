////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/system/process_util.hpp"

#include <absl/strings/str_cat.h>
#include <fast_float/fast_float.h>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/query_context.hpp"
#include "iresearch/utils/system/windows.hpp"

#ifdef _WIN32
#include "iresearch/utils/system/windows_util.hpp"
#ifdef __MINGW32__
// need to manually define this for mingw
extern "C" WINBASEAPI BOOL QueryFullProcessImageNameW(HANDLE, DWORD, LPWSTR,
                                                      PDWORD);
#endif
#else
#include <unistd.h>

#include <cerrno>
#include <csignal>
#endif

// includes for describing the process holding a lock
#if defined(__linux__) || defined(__APPLE__)
#include <pwd.h>
#endif

#if defined(__linux__)
#include <libgen.h>

#include <climits>
#include <cstring>
#elif defined(__APPLE__)
// See e.g.:
// https://opensource.apple.com/source/CarbonHeaders/CarbonHeaders-18.1/TargetConditionals.h.auto.html
#include <TargetConditionals.h>
#if not(defined(TARGET_OS_IPHONE) && TARGET_OS_IPHONE == 1)
#include <libproc.h>
#endif
#endif

namespace duckdb {

int64_t ProcessUtil::CurrentProcessId() {
#ifdef _WIN32
  return static_cast<int64_t>(GetCurrentProcessId());
#else
  return static_cast<int64_t>(getpid());
#endif
}

bool ProcessUtil::ProcessIsRunning(int64_t pid) {
  if (pid <= 0) {
    // not a process id anybody handed out: kill(0) would signal our own process
    // group
    return true;
  }
#ifdef _WIN32
  auto process = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, FALSE,
                             static_cast<DWORD>(pid));
  if (!process) {
    return GetLastError() != ERROR_INVALID_PARAMETER;
  }
  DWORD exit_code = 0;
  auto running =
    GetExitCodeProcess(process, &exit_code) && exit_code == STILL_ACTIVE;
  CloseHandle(process);
  return running;
#else
  // EPERM means it exists and belongs to somebody else
  return kill(static_cast<pid_t>(pid), 0) == 0 || errno == EPERM;
#endif
}

namespace {

std::string FormatProcessDescription(std::string_view process_name,
                                     std::string_view process_owner,
                                     int64_t pid) {
  return absl::StrCat(process_name, process_name.empty() ? "PID " : " (PID ",
                      pid, process_name.empty() ? "" : ")",
                      process_owner.empty() ? "" : " by user ", process_owner);
}

}  // namespace

#if defined(__APPLE__) && !TARGET_OS_IPHONE

std::string ProcessUtil::GetProcessDescription(FileSystem& fs, int64_t pid) {
  std::string process_name, process_owner;
  // macOS >= 10.7 has PROC_PIDT_SHORTBSDINFO
#ifdef PROC_PIDT_SHORTBSDINFO
  struct proc_bsdshortinfo proc;
  if (proc_pidinfo(static_cast<pid_t>(pid), PROC_PIDT_SHORTBSDINFO, 0, &proc,
                   PROC_PIDT_SHORTBSDINFO_SIZE) ==
      PROC_PIDT_SHORTBSDINFO_SIZE) {
    process_name = proc.pbsi_comm;  // only a short version however, let's take
                                    // it in case proc_pidpath() below fails
    auto pw = getpwuid(proc.pbsi_uid);
    if (pw) {
      process_owner = pw->pw_name;
    }
  }
#else
  return std::string();
#endif
  // try to get a better process name (full path)
  char full_exec_path[PROC_PIDPATHINFO_MAXSIZE];
  if (proc_pidpath(static_cast<pid_t>(pid), full_exec_path,
                   PROC_PIDPATHINFO_MAXSIZE) > 0) {
    process_name = full_exec_path;
  }
  return FormatProcessDescription(process_name, process_owner, pid);
}

#elif defined(__linux__)

std::string ProcessUtil::GetProcessDescription(FileSystem& fs, int64_t pid) {
  std::string process_name, process_owner;

  try {
    auto cmdline_file = fs.OpenFile(absl::StrCat("/proc/", pid, "/cmdline"),
                                    FileFlags::FILE_FLAGS_READ);
    auto cmdline = cmdline_file->ReadLine(QueryContext());
    process_name = basename(const_cast<char*>(
      cmdline.c_str()));  // NOLINT: old C API does not take const
  } catch (std::exception&) {
    // ignore
  }

  // we would like to provide a full path to the executable if possible but we
  // might not have rights
  {
    char exe_target[PATH_MAX];
    memset(exe_target, '\0', PATH_MAX);
    auto proc_exe_link = absl::StrCat("/proc/", pid, "/exe");
    auto readlink_n = readlink(proc_exe_link.c_str(), exe_target, PATH_MAX);
    if (readlink_n > 0) {
      process_name = exe_target;
    }
  }

  // try to find out who created that process
  try {
    auto loginuid_file = fs.OpenFile(absl::StrCat("/proc/", pid, "/loginuid"),
                                     FileFlags::FILE_FLAGS_READ);
    auto loginuid = loginuid_file->ReadLine(QueryContext());
    int32_t uid = 0;
    if (fast_float::from_chars(loginuid.data(),
                               loginuid.data() + loginuid.size(), uid)
          .ec == std::errc{}) {
      auto pw = getpwuid(uid);
      if (pw) {
        process_owner = pw->pw_name;
      }
    }
  } catch (std::exception&) {
    // ignore
  }

  return FormatProcessDescription(process_name, process_owner, pid);
}

#elif defined(_WIN32)

std::string ProcessUtil::GetProcessDescription(FileSystem& fs, int64_t pid) {
  auto process = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, FALSE,
                             static_cast<DWORD>(pid));
  if (!process) {
    return std::string();
  }
  std::string process_name;
  WCHAR full_path[MAX_PATH];
  DWORD full_path_size = MAX_PATH;
  if (QueryFullProcessImageNameW(process, 0, full_path, &full_path_size) &&
      full_path_size <= MAX_PATH) {
    process_name = WindowsUtil::UnicodeToUTF8(full_path);
  }
  CloseHandle(process);
  // the owner would need the process token, which we do not ask for
  return FormatProcessDescription(process_name, {}, pid);
}

#else

std::string ProcessUtil::GetProcessDescription(FileSystem& fs, int64_t pid) {
  return std::string();
}

#endif

}  // namespace duckdb
