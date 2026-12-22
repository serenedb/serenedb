# io

Everything between a reader or writer and the disk.

| Directory | What is in it |
|---|---|
| `buffer` | memory in blocks: the pool that limits it, what is evicted, and the temporary files it goes to |
| `cache` | parts of files kept in memory, so that the next query doesn't read them again |
| `files` | file systems (local, in memory, compressed) and buffered reading and writing |

S3, Azure and HTTP are file systems too. They need the network and credentials, so they are in `server/remote/files`.
