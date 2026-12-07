# Known limitations

What fbt-lib does not do yet, and what it costs today.

- uTP throughput and CPU miss their targets on the recorded benchmark (see [benchmarks.md](benchmarks.md)). Milestone 4 removed the in-flight window scans, the byte-wise payload queue and the zero-fill per read from the uTP hot path, but the measured numbers did not move: about 579 Mbit/s at 42.7 % of a core per 100 Mbit/s, against targets of 1000 Mbit/s and 15 %, with TCP at about 5100 Mbit/s. About 90 % of the on-CPU time is system calls (one `sendto` and one `recvfrom` per 1.4 KiB datagram, plus the reactor wakeups), and batching them (`sendmmsg`, `recvmmsg`, GSO) needs platform FFI, which the no-unsafe rule rules out.
- The CPU of 1 000 idle torrents meets its target from 0.8.0: a torrent that is seeding or paused with nothing going on ticks every `Settings::idle_status_interval` (5 s) instead of twice a second, and the benchmark column measured 0.18–0.20 % against 0.82–1.70 in every earlier release. The cost of that is granularity: an idle torrent's rates, `active_time` and `seeding_time`, and its seed-ratio and seed-time checks, refresh at the idle period (state changes publish immediately; a download with peers or work running keeps the fast tick).
- Reading a skipped file of a finished torrent switches its state between `Seeding` and `Downloading` once per piece until the window is written. It is parked for a later fix.
- LSD joins the multicast group on the default interface only, and on a host with no default route it fails to start: the session then runs without LSD.
- `bind` does not bind name resolution: host names are still looked up with the system resolver.
- `bind` binds source addresses, not an interface: which interface a packet leaves by is the system's routing decision.
