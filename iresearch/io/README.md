# io

Everything between a reader or writer and the disk.

| Directory | What is in it |
|---|---|
| `buffer` | memory in blocks: the pool that limits it, what is evicted, and the temporary files it goes to |
| `cache` | parts of files kept in memory, so that the next query doesn't read them again, objects made from files, and reading ahead |
| `files` | the interface of a file system, the local one, one in memory and one that chooses by the path, compressed files, lists of files, and buffered reading and writing |

S3, Azure and HTTP need credentials and are in `server/remote/files`.
