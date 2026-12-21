////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <sys/syscall.h>

#include <cstddef>
#include <cstdint>

#include "iresearch/utils/cpu_features.hpp"

#if defined(__x86_64__)
#include <cpuid.h>
#elif defined(__linux__) && defined(__aarch64__)
#include <elf.h>
#endif

#if defined(__GLIBC__) && SDB_STATIC
#include <nss.h>
#endif

#if defined(__linux__) && (defined(__x86_64__) || defined(__aarch64__))

namespace irs {
namespace {

long Syscall(long number, long first, long second, long third) {
#if defined(__x86_64__)
  long result = 0;
  __asm__ volatile("syscall"
                   : "=a"(result)
                   : "a"(number), "D"(first), "S"(second), "d"(third)
                   : "rcx", "r11", "memory");
  return result;
#else
  register long x8 __asm__("x8") = number;
  register long x0 __asm__("x0") = first;
  register long x1 __asm__("x1") = second;
  register long x2 __asm__("x2") = third;
  __asm__ volatile("svc 0" : "+r"(x0) : "r"(x8), "r"(x1), "r"(x2) : "memory");
  return x0;
#endif
}

struct Message {
  char text[512];
  size_t size = 0;
};

void Append(Message& message, const char* part) {
  while (*part != '\0' && message.size < sizeof(message.text)) {
    message.text[message.size++] = *part++;
  }
}

[[noreturn]] void Fail(const Message& message) {
  Syscall(SYS_write, 2, reinterpret_cast<long>(message.text),
          static_cast<long>(message.size));
  Syscall(SYS_exit_group, 1, 0, 0);
  __builtin_unreachable();
}

#if defined(__x86_64__)
bool Supported(const RequiredCpuFeature& feature, const long*) {
  uint32_t registers[4] = {};
  if (!__get_cpuid_count(feature.leaf, 0, &registers[0], &registers[1],
                         &registers[2], &registers[3]) ||
      (registers[static_cast<uint8_t>(feature.reg)] & feature.mask) !=
        feature.mask) {
    return false;
  }
  if (feature.state == CpuState::kNone) {
    return true;
  }
  uint32_t eax = 0;
  uint32_t ebx = 0;
  uint32_t ecx = 0;
  uint32_t edx = 0;
  if (!__get_cpuid(1, &eax, &ebx, &ecx, &edx) || (ecx & bit_OSXSAVE) == 0) {
    return false;
  }
  uint32_t low = 0;
  uint32_t high = 0;
  __asm__("xgetbv" : "=a"(low), "=d"(high) : "c"(0));
  const uint64_t enabled = (uint64_t{high} << 32) | low;
  const uint64_t needed = feature.state == CpuState::kAvx ? 0x6 : 0xe6;
  return (enabled & needed) == needed;
}
#else
bool Supported(const RequiredCpuFeature& feature, const long* stack) {
  const long* entry = stack + 1 + stack[0] + 1;
  while (*entry != 0) {
    ++entry;
  }
  for (++entry; entry[0] != AT_NULL; entry += 2) {
    if (entry[0] == AT_HWCAP) {
      return (static_cast<uint64_t>(entry[1]) & feature.mask) == feature.mask;
    }
  }
  return false;
}
#endif

}  // namespace
}  // namespace irs

extern "C" {

[[gnu::used, gnu::visibility("hidden")]] void SdbCheckCpu(const long* stack);

void SdbCheckCpu(const long* stack) {
  using irs::kRequiredCpuFeatures;
  bool supported = true;
  for (const auto* feature = kRequiredCpuFeatures; feature->name; ++feature) {
    supported = supported && irs::Supported(*feature, stack);
  }
  if (supported) {
    return;
  }
  const char* program =
    stack[0] > 0 ? reinterpret_cast<const char*>(stack[1]) : "";
  const char* name = program;
  for (const char* c = program; *c != '\0'; ++c) {
    if (*c == '/') {
      name = c + 1;
    }
  }
  irs::Message message;
  irs::Append(message, name);
  irs::Append(message, " cannot run on this CPU: it lacks");
  for (const auto* feature = kRequiredCpuFeatures; feature->name; ++feature) {
    if (!irs::Supported(*feature, stack)) {
      irs::Append(message, " ");
      irs::Append(message, feature->name);
    }
  }
  irs::Append(message, "\n");
  irs::Fail(message);
}

[[gnu::naked, gnu::used]] void SdbStart();

void SdbStart() {
#if defined(__x86_64__)
  __asm__(
    "mov %rdx, %r12\n"
    "mov %rsp, %rbx\n"
    "mov %rsp, %rdi\n"
    "call SdbCheckCpu\n"
    "mov %rbx, %rsp\n"
    "mov %r12, %rdx\n"
    "jmp _start\n");
#else
  __asm__(
    "mov x19, x0\n"
    "mov x20, sp\n"
    "mov x0, sp\n"
    "bl SdbCheckCpu\n"
    "mov sp, x20\n"
    "mov x0, x19\n"
    "b _start\n");
#endif
}

}  // extern "C"

#if defined(__GLIBC__) && SDB_STATIC

namespace irs {
namespace {

void UseBuiltinNameServices(int, char**, char**) {
  struct Database {
    const char* name;
    const char* services;
  };
  constexpr Database kDatabases[] = {
    {"aliases", "files"},   {"ethers", "files"},       {"group", "files"},
    {"gshadow", "files"},   {"hosts", "files dns"},    {"initgroups", "files"},
    {"netgroup", "files"},  {"networks", "files dns"}, {"passwd", "files"},
    {"protocols", "files"}, {"publickey", "files"},    {"rpc", "files"},
    {"services", "files"},  {"shadow", "files"},
  };
  for (const auto& database : kDatabases) {
    if (__nss_configure_lookup(database.name, database.services) != 0) {
      Message message;
      Append(message, "cannot limit the name service database ");
      Append(message, database.name);
      Append(message, " to ");
      Append(message, database.services);
      Append(message, "\n");
      Fail(message);
    }
  }
}

[[gnu::used, gnu::section(".preinit_array")]] void (*gUseBuiltinNameServices)(
  int, char**, char**) = &UseBuiltinNameServices;

}  // namespace
}  // namespace irs
#endif
#endif
