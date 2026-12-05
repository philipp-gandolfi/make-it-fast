# CPython — Inlined comprehensions (PEP 709)

- Category — Programming Language
- Entry type — External case study
- Status — 📄 published numbers checked against the source · replay pending
- Primary source — Carl Meyer, PEP 709 "Inlined comprehensions", Python 3.12, https://peps.python.org/pep-0709/

## Measure

- Baseline — List, dict and set comprehensions are compiled as nested functions. Every evaluation creates a function object and a new frame.

## Remodel

- Change — Comprehensions are inlined into the code where they are defined. Isolation of the iteration variable is kept by pushing and popping clashing locals on the stack.

## Prove

| Scenario | Before | After |
| --- | --- | --- |
| Microbenchmark of a comprehension alone | baseline | up to 2× faster |
| Sample benchmark derived from real-world code that uses many comprehensions | baseline | 11% faster |

- Limits — Ordinary programs gain far less than the microbenchmark. Some visible behavior changed, for example in tracebacks and `locals()`; the PEP documents the details.
- Replay results — pending. Compare CPython 3.11 and 3.12 with `pyperf` on the same machine.
