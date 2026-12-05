# Contributing to make-it-fast

Submit one case study or module per pull request. Write repository content in English. Use the [entry template](docs/entry-template.md) and add one line to the relevant README category. Link primary sources and reuse only material you have permission to distribute.

## Measure

Pin both revisions, dependencies, runtime flags and inputs. Declare the main metric, its unit and the workload before measuring. Show where the baseline spends its time. Provide public data or a deterministic generator, plus commands a reviewer can run in a clean environment.

## Remodel

Explain the architectural change and the work it removes. Keep the functional contract, the workload and the hardware budget equivalent. Verify outputs, errors, concurrency and durability where they matter. If a different contract is useful, measure it and name it separately.

## Prove

Report before and after in the same units. Use at least five paired runs by default and explain any deviation. Record cache state, warm-up, run order, individual samples, spread and failures. For services, report tail latency at the same offered load, or throughput at the same latency and error targets. Include secondary costs and regressions. Compute speedup as before / after for elapsed time and after / before for throughput.

For external case studies, link the original numbers and the public reproduction materials. A case enters the README as 📄 when its published numbers have been checked against the primary source, and as 🔁 once someone has replayed it with raw results. An author's claim alone stays in [cases/CANDIDATES.md](cases/CANDIDATES.md) until the evidence is complete.

For showcase modules, run the correctness suite and attach paired baseline and remodel results.

## AI assistance

Disclose AI help in every submission. Write `None`, or name the tool, the parts it assisted with, and how you checked the output. This applies to drafting, translation, source discovery, code and benchmarks. Check every citation against the primary source and run any AI-assisted code or benchmark command you submit. Contributors are responsible for the numbers, the rights and the correctness.

## Review checklist

- [ ] The primary source, inputs, revisions and run commands are public.
- [ ] Before-and-after numbers are in the same units, with the spread across runs.
- [ ] Both variants meet the stated contract, and the gain is larger than the run-to-run variation.
- [ ] Trade-offs, licenses and AI assistance are documented.
