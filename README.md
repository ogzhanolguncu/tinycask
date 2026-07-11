# tinycask

Log structured KV store written in Go for educational purposes. Implementation is loyal to the original paper https://riak.com/assets/bitcask-intro.pdf with some improvements on top.

This implementation is loyal to the original paper in many aspects, but differs from it in some cases for performance and safety, to see if I can push it further without adding too much complexity.

## Improvements over the paper

**mmap for immutable reads.** Original paper does not mention how to speed up immutable file reads, so I went with `mmap` otherwise you constantly have to do the `pread` syscall which isn't optimal. See the difference below:

```sh
Result
BenchmarkReadPath/mmap-14     39854751    27.31 ns/op    128 B/op    1 allocs/op
BenchmarkReadPath/pread-14     3561026   330.4  ns/op    160 B/op    1 allocs/op
```

Crashing during a merge is safe in this implementation. Merge writes to temp `.merge` files, renames them into place, fsyncs the directory, and only then deletes the old segments. The old segments stay around until the new ones are fully durable, so a crash at any point leaves you with either the old set or a reconcilable mix, a simple restart fixes the process and won't corrupt stored data. Any leftover `.merge` files are cleaned up on open.
After creating or renaming segment files I fsync the directory, not just the file data. Without it a crash can lose a rename even though the bytes hit disk. This is what actually makes the crash-safe merge above hold.

Partial writes roll back automatically and the file is marked corrupted (`broken`), so the store refuses further writes instead of silently continuing.

During replay, a torn tail on the active segment(incase it dies "mid-write") is truncated back to the last good record.

The store runs auto merge based on the dead bytes in immutable segments. It fires when the dead/total byte ratio exceeds the threshold.

During replay and merge, if we hit a conflict we resolve it with epoch-based last-write-wins. Every record epoch, and merge preserves the original epoch, so a write that lands during a merge still wins, no matter which file physically sorts later. This will probably break when doing distributed bitcask because epochs will drift. Different machines different times.

`Fold`/`Keys` snapshot the keyset under a short read lock instead of holding the lock for the whole scan, otherwise huge stores with many keys would keep the store locked the entire time. Each key is re-checked at read time, so concurrent deletes/overwrites are handled.

CRC is checked on every read for extra safety. Dropping this would probably buy some more speed, it could have been optional, might make it so later.

## Future Improvements 

Some improvements I will probably never do due to laziness

Batched writes, because right now every write also does a syscall which buys us durability, but costs performance. We could buffer these first then flush to the disk, but crash mid-write would wipe the entire buffer.

More granular locking through sharding the keydir, that would probably make it go a bit faster. Because right now `Put` holds the lock for entire keydir.

TTL, like fully fledged riak implementation.
