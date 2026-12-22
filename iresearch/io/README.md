# io

Everything between a reader or writer and the disk.

| Directory | What is in it |
|---|---|
| `buffer` | memory in blocks: the pool that limits it, what is evicted, and the temporary files it goes to |
| `cache` | parts of files kept in memory, so that the next query doesn't read them again |
| `files` | the interface of a file system, the local one and one in memory, and buffered reading and writing |

Choosing a file system by the path, compressed files and what a statement may open are in `server/database/files`; S3, Azure and HTTP need the network and credentials and are in `server/remote/files`.
