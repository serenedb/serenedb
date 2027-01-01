# index

An index is a list of segments, and a written segment never changes. This directory writes segments from rows, reads them, marks their documents as deleted, and merges them into larger ones. What a segment looks like on disk is in `formats`. When the database does all this, what it logs and which transaction sees what is in `server/storage`.

Outside of the directories is what they share: what is known about a field (`field_meta`, `column_info`, `features`), the files of an index (`files`, `file_names`), and which segments to merge (`compaction_policy`).

| Directory | What is in it |
|---|---|
| `docs_mask` | the deleted documents of a segment |
| `inverter` | the way from tokens to sorted terms with their postings, in memory until the segment is written |
| `merge` | merging segments: which terms and postings go together, in which order, split into units of work |
| `segment` | a segment and what is known about it: its meta, reader, writer and the list of them |
