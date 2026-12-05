# Linux UDP receiver — Receive work sharded across SO_REUSEPORT sockets

- Category — Network Stack
- Entry type — External case study
- Status — 📄 published numbers checked against the source · replay pending
- Primary source — Marek Majkowski, Cloudflare blog, "How to receive a million packets per second", 16 June 2015, https://blog.cloudflare.com/how-to-receive-a-million-packets

## Measure

- Baseline — One receiving process, pinned to one CPU, reads from one socket.
- Workload — UDP packets with 32 bytes of payload (74 bytes on the wire), sent with `sendmmsg` and received with `recvmmsg`.
- Bottleneck — All packets funnel through one receive queue and one socket.

## Remodel

- Change — The network card spreads packets across several receive queues, and several receiving threads each own a socket bound to the same port with `SO_REUSEPORT`. The receiving threads are placed on chosen CPUs.

## Prove

| Metric | One pinned receiver | Four receivers with SO_REUSEPORT |
| --- | ---: | ---: |
| Packets per second | about 360,000–374,000 | about 1.11–1.15 million |

- Limits — The result depends on how the network card spreads packets across receive queues and on where the receiving threads run.
- Replay results — pending.
