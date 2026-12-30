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

#include "postgres.h"

#include "nodes/parsenodes.h"
#include "pg_serenedb.h"

typedef struct Searches {
  bool words;
  const char* no_words;
  const char* no_vectors;
} Searches;

extern void FindSearches(Query* query, Searches* found);
extern bool IsTextSearch(const OpExpr* call);
extern bool IsDistance(const OpExpr* call);
extern bool IsScore(const Node* node);
extern bool IsVector(Oid type);
