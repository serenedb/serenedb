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

size_t inet_html_unescaped_get_required_size(const char* input_data,
                                             size_t input_size);
void inet_html_unescape(const char* input_data, size_t input_size,
                        char* result_data, size_t result_size);
