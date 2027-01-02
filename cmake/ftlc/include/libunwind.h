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

#pragma once

typedef struct {
  int unused;
} unw_context_t;
typedef struct {
  int unused;
} unw_cursor_t;
typedef unsigned long unw_word_t;

enum {
  UNW_REG_IP = -1,
};

static inline int unw_getcontext(unw_context_t* context) {
  (void)context;
  return -1;
}

static inline int unw_init_local(unw_cursor_t* cursor, unw_context_t* context) {
  (void)cursor;
  (void)context;
  return -1;
}

static inline int unw_get_reg(unw_cursor_t* cursor, int reg,
                              unw_word_t* value) {
  (void)cursor;
  (void)reg;
  *value = 0;
  return -1;
}

static inline int unw_step(unw_cursor_t* cursor) {
  (void)cursor;
  return 0;
}
