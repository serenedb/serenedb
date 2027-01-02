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

#include <errno.h>
#include <pthread.h>
#include <stddef.h>
#include <stdlib.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <unistd.h>

#include "ftlc_compat.h"

ssize_t preadv(int fd, const struct iovec* iov, int count, off_t offset) {
  return syscall(SYS_preadv, fd, iov, count, offset, 0L);
}

ssize_t pwritev(int fd, const struct iovec* iov, int count, off_t offset) {
  return syscall(SYS_pwritev, fd, iov, count, offset, 0L);
}

ssize_t preadv2(int fd, const struct iovec* iov, int count, off_t offset,
                int flags) {
  return syscall(SYS_preadv2, fd, iov, count, offset, 0L, flags);
}

int backtrace(void** frames, int size) {
  (void)frames;
  (void)size;
  return 0;
}

char** backtrace_symbols(void* const* frames, int size) {
  (void)frames;
  char** names = malloc((size_t)(size > 0 ? size : 1) * sizeof(char*));
  for (int i = 0; names != NULL && i < size; ++i) {
    names[i] = "";
  }
  return names;
}

int malloc_trim(size_t pad) {
  (void)pad;
  return 0;
}

char* secure_getenv(const char* name) { return getenv(name); }
