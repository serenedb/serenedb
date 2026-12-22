---
redirect_from:
    - /docs/cookbook/search/chunks-and-embeddings
title: "RAG chunking strategies in SQL"
sidebar_label: Chunks and Embeddings
sidebar_position: 4
description: "Chunking strategies for RAG compared on 2,114 questions: paragraphs, sentences, word windows, overlap and semantic chunking. Run each in SQL, embed the chunks and search them."
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# RAG chunking strategies in SQL

Chunking splits long documents into passages and gives each passage its own embedding. A search then returns the passage that answers a question.

This recipe compares chunking strategies on 2,114 questions. It then splits and embeds documents in SQL with [`split_text`](../../../reference/sql/functions/search/tokenizers/split-text.md) and [`ai_embed`](../../../reference/sql/functions/ai.md#ai_embed).

The chunks are what a [vector database for RAG](https://serenedb.com/use-cases/rag-database) retrieves for the chat model.

## Which chunking strategy to use {#compare}

**The best chunking strategy in this comparison: split by paragraph, and split only the paragraphs that are too long for your embedding model.** No other strategy found more answers, with the answer in the top 5 chunks for 88.2% of the questions:

| Chunks | Words per chunk | Top 1 | Top 5 | Top 10 | Words in the top 5 |
|---|---:|---:|---:|---:|---:|
| Paragraphs | 123 | 64.9% | 88.2% | 93.4% | 614 |
| Paragraphs, split if longer than 190 words | 112 | 64.9% | 88.2% | 93.3% | 562 |
| 5 sentences, 1 shared, within a paragraph | 93 | 63.5% | 87.3% | 92.8% | 474 |
| 5 sentences, 1 shared | 119 | 60.1% | 85.1% | 90.5% | 606 |
| 200 words, 40 shared | 198 | 56.5% | 84.0% | 91.7% | 988 |
| 5 sentences | 118 | 55.5% | 83.6% | 90.4% | 605 |
| 100 words, 20 shared | 99 | 57.3% | 83.2% | 90.2% | 496 |
| 1 sentence | 24 | 60.0% | 82.4% | 87.7% | 121 |
| 100 words | 99 | 55.8% | 80.7% | 87.7% | 494 |
| Semantic | 118 | 49.0% | 74.0% | 81.8% | 894 |
| 400 words | 386 | 46.4% | 73.6% | 83.1% | 1,943 |

"Shared" is the text that a chunk repeats from the one before it. "Top 5" is the share of questions for which one of the five nearest chunks comes from the right article and contains the answer. "Words in the top 5" is how much text a chat model has to read.

The questions are every fifth one of the [SQuAD 1.1](https://huggingface.co/datasets/rajpurkar/squad) validation set, and the documents are its 48 Wikipedia articles. All chunks are embedded with `all-minilm`.

- **Paragraph borders help.** Chunks of five sentences found more answers when they stopped at the end of a paragraph.
- **Overlap helps.** With 20 shared words, chunks of 100 words found the answer in the top 5 for 83.2% of the questions instead of 80.7%.
- **Long chunks find less.** 400 words are more than `all-minilm` reads, so the vector covers only the first part of the chunk.
- **Semantic chunking found less than paragraphs.** It starts a chunk where two neighboring sentences are least alike, here at the largest 20% of all distances. Its longest chunk had 1,763 words.

Each question in this dataset was written for one paragraph, which favors paragraphs. [Score your own documents](#measure) before you decide.

## Why split documents

- An embedding model reads a limited number of tokens. `all-minilm` reads 256, which is about 190 English words, and ignores the rest.
- An embedding is one vector for the whole text. The more topics the text covers, the less the vector says about each of them.
- In RAG, a chat model reads the passages that the search returns. Short passages keep its prompt small.

## Split documents into paragraphs {#paragraphs}

Use paragraphs when your documents have them and each one stays within what your embedding model reads. They found the most answers in the comparison.

`documents` holds two short manuals. A blank line ends each paragraph:

<SqlLogicTest id="search/recipes/indexing/chunks-and-embeddings/documents" />

`split_text` with `break := 'paragraph'` returns a list of paragraphs. `unnest` turns the list into rows, and `WITH ORDINALITY` numbers them:

<SqlLogicTest id="search/recipes/indexing/chunks-and-embeddings/paragraphs" />

## Split into chunks that overlap {#overlap}

Use overlapping windows when the text has no paragraphs, such as transcripts, logs or extracted PDF text. The border between two chunks can cut an answer in half. When neighboring chunks share some text, one of them is more likely to hold the whole answer.

This function joins `size` parts into one chunk and repeats the last `overlap` parts in the next chunk:

<SqlLogicTest id="search/recipes/indexing/chunks-and-embeddings/sliding_windows" />

Three sentences per chunk, one of them shared:

<SqlLogicTest id="search/recipes/indexing/chunks-and-embeddings/sentences" />

Chunks 2 and 3 each mix two topics, because these windows ignore the paragraphs.

`overlap` has to be smaller than `size`. Otherwise the function returns an empty list.

Other ways to split a text:

| Split by | Expression |
|---|---|
| Words | `sliding_windows(string_split(body, ' '), 100, 20)` |
| Lines | `sliding_windows(split_text(body, break := 'line'), 20, 5)` |
| Markdown headings | `string_split_regex(body, '\n## ')` |

The last one returns one chunk per section, without the `##` in front of its heading.

## Split only long paragraphs {#long-paragraphs}

Use this when some paragraphs are longer than your embedding model reads. It found as many answers as whole paragraphs and gives the chat model less text to read.

Paragraphs of up to 190 words stay whole, and longer ones become chunks of five sentences:

<SqlLogicTest id="search/recipes/indexing/chunks-and-embeddings/long_paragraphs" hideResult />

An English word is about 1.3 tokens for `all-minilm`, so 190 words fill the 256 tokens it reads. Choose the limit for your model and language.

## Embed the chunks {#embed}

The examples use a local [Ollama](https://ollama.com/) server with the `all-minilm` embedding model. Any provider with an OpenAI-compatible API works too, see [Providers](../../../reference/sql/functions/ai.md#providers):

<SqlLogicTest id="search/recipes/indexing/chunks-and-embeddings_ollama/secret" />

Store one row per chunk, with its document and its position:

<SqlLogicTest id="search/recipes/indexing/chunks-and-embeddings_ollama/chunks" />

Then fill the vectors. With `sdb_ai_throw_on_error` off, a chunk whose request fails keeps a `NULL` vector. Run the same `UPDATE` again and it sends only those chunks:

<SqlLogicTest id="search/recipes/indexing/chunks-and-embeddings_ollama/embed" />

The title in front of each chunk says what the text is about. In the comparison, it raised the top 5 from 82.4% to 84.0% for single sentences and from 88.2% to 88.5% for paragraphs.

In a large table, update one range of `document_id` at a time. An `UPDATE` that is interrupted stores nothing.

## Search the chunks {#search}

One [inverted index](../../index.md) covers the text for keyword search and the vectors for [vector search](../../vector-search.md):

<SqlLogicTest id="search/recipes/indexing/chunks-and-embeddings_ollama/index" />

Embed the question with the same model and sort the chunks by distance:

<SqlLogicTest id="search/recipes/indexing/chunks-and-embeddings_ollama/search" />

A [keyword search](../../bm25-vs-tf-idf.md) for the same question puts the paragraph about old beans first, because it contains the word *taste*. [Semantic and Hybrid Search](../../hybrid-search.md) shows how to combine both rankings.

## Search sentences and return their paragraph {#sentences}

Use this when the search has to find a short fact and the chat model needs the text around it. A vector for a single sentence is more precise, and a whole paragraph gives the chat model more context. To get both, embed the sentences and return the paragraphs they belong to. This is also called small-to-big or parent document retrieval.

`sentences` holds one vector for each sentence of a chunk:

<SqlLogicTest id="search/recipes/indexing/chunks-and-embeddings_ollama/sentences" />

The search takes the 100 nearest sentences and sorts their paragraphs by the nearest one:

<SqlLogicTest id="search/recipes/indexing/chunks-and-embeddings_ollama/sentence_search" />

A search over the paragraph vectors puts the paragraph about the green light first for this question.

With the questions and paragraphs of the comparison, the sentence vectors found more answers than the paragraph vectors:

| Search | Top 1 | Top 5 | Top 10 |
|---|---:|---:|---:|
| Paragraph vectors | 64.9% | 88.2% | 93.4% |
| Sentence vectors | 73.4% | 91.4% | 95.0% |
| Keywords (BM25) | 81.6% | 94.8% | 97.0% |
| Keywords and paragraph vectors | 77.1% | 95.4% | 98.0% |

The sentences need about five times as many vectors, 10,606 instead of 2,067 in this comparison. The last row merges both rankings with [Reciprocal Rank Fusion](../ranking/reciprocal-rank-fusion.md). The questions in SQuAD repeat many words of their paragraph, which favors the keyword search.

## Score your own documents {#measure}

Collect questions that your users ask. For each one, store the document and a phrase from the passage that answers it:

<SqlLogicTest id="search/recipes/indexing/chunks-and-embeddings_ollama/questions" />

A chunk is a hit when it comes from that document and contains the phrase. These labels stay valid when you split the documents in another way:

<SqlLogicTest id="search/recipes/indexing/chunks-and-embeddings_ollama/score" />

`top_1` and `top_3` are the percentages of questions with a hit in the first chunk and in the first three. The miss in `top_1` is the question about the orange light, which the sentence search answers.

With 50 questions, each one counts for 2%. To compare strategies that are close to each other, use several hundred. [RAG Evaluation](../ranking/rag-evaluation.md) shows how to grade the labels and compute recall, MRR and nDCG.

## Keep the chunks up to date {#update}

When a document changes, replace its chunks in the same transaction:

<SqlLogicTest id="search/recipes/indexing/chunks-and-embeddings_ollama/replace" />

Other sessions see the old chunks until the `COMMIT`. If the provider fails, the `INSERT` raises an error, and a `ROLLBACK` keeps the old chunks.

Replace the rows in `sentences` in the same way. If you switch to another embedding model, embed all chunks again, because vectors of different models can't be compared.

## See also

- [RAG Evaluation](../ranking/rag-evaluation.md): measure keyword, vector and hybrid searches
- [Reranking](../ranking/reranking.md): sort the chunks that a search found with a second model
- [Semantic and Hybrid Search](../../hybrid-search.md): combine keywords and vectors
- [Vector Search](../../vector-search.md): index types, filters and quantization
- [AI Functions](../../../reference/sql/functions/ai.md): providers, retries and limits for `ai_embed`
