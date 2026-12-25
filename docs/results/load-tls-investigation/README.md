# The load test after TLS (D107)

Runs of `scripts/load-test.sh` on the TLS build (Shift 11, D100), kept as evidence. The README's load-test numbers come
from the last full run, in `docs/results/load-*.json`. All ran on the laptop of DESIGN §15.1 (4 GB of RAM for WSL).

1. **`1-before-connection-cap/`** (2026-11-25): the full run on Shift 11's code, before the cap. 25 events/s was
   sustained; at 50 events/s the API answered only 15,542 of 30,000 requests (13,018 transport errors, 1,440 skipped)
   and the Driftline JVM's longest garbage-collection pause was 42.6 s. v1.0, without TLS, had sustained 50 events/s
   with a longest pause of 0.18 s. Once answers slowed, the generator held up to 1,024 connections open.
2. **`2-connection-cap-at-50/`** (2026-11-25): one step at 50 events/s (`LOAD_RATES=50`) after capping Tomcat at 256
   open connections, the rest waiting in the operating system's accept queue. The longest pause fell to 0.9 s and
   29,425 of 30,000 requests were accepted; 575 transport errors remained, so by the method's rule (no error at all)
   50 events/s was still not sustained.
3. **`3-full-run-capped/`** (2026-12-25): a full run with the cap. Only its log was kept; its step files were deleted
   before run 5 wrote to the same folder. 25 and 20 events/s were sustained; at 50 events/s, 9,069 transport errors,
   678 skipped and 60 rejected (503, the event log unavailable), the backlog grew 7.35 records/s, and one collection
   stopped the JVM for 23.8 s. The Driftline container's memory (in the run's container samples, not kept) rose from
   422 MB to 510 MB of its 512 MB limit in the three minutes before that pause, so its pages were being swapped. The
   step at 12 events/s was INVALID: the machine paused for 84 s.
4. **`4-native-memory-at-50/`** (2026-12-25): one step at 50 events/s with `-XX:NativeMemoryTracking=summary` added for
   this run only, sampled every 30 s by `jcmd VM.native_memory summary` from a JDK container in the same PID namespace
   (no collection forced), with the container's cgroup memory alongside (`nmt.txt`). The container stayed near 470 MB
   with nothing swapped; every native area was flat but the JIT code cache (51 MB to 67 MB as code warmed); the
   longest pause was 0.67 s. 171 transport errors still came from one stall of about 9 s (up to 442 requests in
   flight), during which the whole machine was short of memory: 60 to 200 MB free, pages swapped in, disk reads, up to
   21% of CPU time waiting on I/O, and Kafka near its 640 MB limit. No memory grew inside Driftline.
5. **The README's run** (2026-12-25, `docs/results/load-*.json`): 25, 50 and 40 events/s sustained; 100 events/s and
   the re-run at 25 events/s were INVALID because the machine swapped.

So the cap bounds what open connections can hold, but it is not what decides 50 events/s: with TLS on every link,
Kafka, PostgreSQL and Driftline all need more CPU and memory than before, and on this laptop 50 events/s sits at the
edge of its memory. Of four capped attempts at 50 events/s (runs 2 to 5), one was sustained.
