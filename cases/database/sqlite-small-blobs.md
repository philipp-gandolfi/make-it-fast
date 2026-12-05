# SQLite — Small blobs in one database instead of one file each

- Category — Database
- Entry type — External case study
- Status — 📄 published numbers checked against the source · replay pending
- Primary source — SQLite documentation, "35% Faster Than The Filesystem", https://www.sqlite.org/fasterthanfs.html

## Measure

- Baseline — Every blob is stored as its own file and read with the usual open, read and close calls.
- Workload — 100,000 blobs of about 10 KB each, measured with the `kvtest` program from the SQLite source tree.
- Bottleneck — The source attributes the difference to the open and close calls that every separate file needs.

## Remodel

- Change — All blobs live in one SQLite database and are read through a prepared lookup by key.

## Prove

| Scenario | Separate files | One SQLite database |
| --- | --- | --- |
| Reads, typical result | baseline | about 35% faster |
| Reads, Windows 10 | baseline | about 5× faster |
| Reads with memory-mapped I/O, macOS and Android | baseline | about 2× faster |
| Reads with memory-mapped I/O, Windows | baseline | more than 10× faster |
| Disk space | baseline | about 20% less |

- Limits — The gain depends heavily on the operating system, the filesystem and the cache state.
- Replay results — pending. Use the documented `kvtest` setup, the same objects and the same cache state for both read paths.
