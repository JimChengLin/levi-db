# levi-db
[![Build Status](https://travis-ci.org/JimChengLin/levi-db.svg?branch=master)](https://travis-ci.org/JimChengLin/levi-db)
[![Coverage Status](https://coveralls.io/repos/github/JimChengLin/levi-db/badge.svg?branch=master)](https://coveralls.io/github/JimChengLin/levi-db?branch=master)

### Task List:
- [ ] URGENCY - compaction
- [ ] Repair tools
- [ ] Use MemTable
- [ ] Improve \[iterator \[Seek, Next\], AddInternal, Store Add\] algorithm
- [ ] May \[add, del\] when iterate(in-memory snapshot)
- [ ] May sync when \[add, del\]
- [ ] Richer operation info
- [ ] Use entropy encoder
- [ ] Add Iterator::Prefetch
- [ ] Safer exception handle
- [ ] Transation support
- [ ] Persistent snapshot(hot backup)

### Thanks:
- LevelDB
- RocksDB
- Divsufsort
- CritBitTree
- People who shares knowledge freely

## License

The original work by JimChengLin is licensed under the [MIT + NO CLAUDE License (MITNC-1.0)](LICENSE).

Code from [LevelDB](third_party/leveldb/LICENSE) and [cpp-lru-cache](third_party/cpp-lru-cache/LICENSE) retains its original licenses. Submodules retain their own licenses.
