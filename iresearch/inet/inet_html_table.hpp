////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <stddef.h>
#include <stdint.h>

typedef struct INET_HTMLEntity INET_HTMLEntity;
struct INET_HTMLEntity {
  const char* name;
  uint32_t codepoints[2];
};
struct INET_HTMLEntity* inet_html_entity_lookup(const char* str, size_t len);
