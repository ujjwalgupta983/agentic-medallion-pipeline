# The 823 duplicate claims, tested against chance

Run it: `uv run python -m analysis.duplicates` (~13s).

**823 tickets carry a resolution note saying `"Duplicate of ticket #N"`. Every single pointer
resolves to a real ticket ID in the file.** That looks like strong evidence for merging them.

It is not. **100% resolvability is the trap.** It proves the number is in range, which is exactly
what a random draw from the id column also produces. It is not evidence that the two tickets describe
the same event.

---

## 1. Do claimed pairs resemble each other more than dice?

Each claimed pair is compared against two baselines of 50,000 pairs: uniform-random, and
child-matched (same distribution of citing tickets, random targets).

| signal | claimed | random | matched | delta | p | reading |
|---|---:|---:|---:|---:|---:|---|
| same building | 6.80% | 5.82% | 5.78% | +0.99pp | 0.230 | indistinguishable from chance |
| same category | **1.70%** | 2.80% | 2.73% | **−1.10pp** | 0.058 | indistinguishable from chance |
| same category (canon) | 8.57% | 9.54% | 9.43% | −0.97pp | 0.350 | indistinguishable from chance |
| description Jaccard | 0.0409 | 0.0424 | 0.0423 | −0.0016 | 0.582 | indistinguishable from chance |
| identical description | 0.12% | 0.08% | 0.09% | — | — | 1 pair; chance predicts 0.7 |

**Two signals land *below* chance.** Not one is above it.

---

## 2. Absence of evidence is a weak argument, so the analysis goes further

**It reproduces the generator.** For 801 of the 823, `target = child's ticket number − Uniform{1..50}`
— χ² **41.4** against df = 49 (5% critical value 66.3). That is a rule which reads **no field of the
ticket at all**. Going from "no evidence of signal" to "here is the rule that produced these claims"
is the difference between a defensible decision and a lucky one.

**Half the claims are chronologically impossible.** Ticket numbers do not encode time, so **414 of
823 point at a ticket created *later* than the "duplicate" citing it.**

**The null is informative, not underpowered.** Minimum detectable effect is **+3.2pp**; a genuinely
related pair scores **+76.7pp**, which is 24× the threshold. Measured: **+1.0pp, p = 0.230**. The test
had the power to find an effect twenty times smaller than a real duplicate relationship and found
nothing.

**Positive control.** Real same-template pairs score **82.5% building agreement and 0.91 similarity**.
The instrument is not stuck on "no".

---

## 3. What the pipeline does about it

Silver records the claim and stops: `unverified_dup_claim` on the row, the target number kept, the
row kept. That leaves the claim **countable, auditable and reversible**.

Merging on these claims would silently delete **823 rows, 8.0% of the dataset**, by folding unrelated
tickets together — and it would go undetected, because the evidence disappears with the rows.

---

## 4. The analysis found its own failure mode

At a 2,000-pair baseline the verdict **flips** to "corroborated" on sampling noise. The one way this
method fails is a baseline too noisy to compare against, and it fails by *inventing* a signal rather
than by missing one.

Guarded three ways: a minimum baseline size, printed confidence intervals on every baseline figure
(`same building 5.82% ± 0.21pp` at N = 50,000), and a test that pins the behaviour.

The near/far split is also reported honestly rather than rounded away: **801 of 823 fit the
`− Uniform{1..50}` rule, 22 do not**, and every claim whose gap exceeds the threshold comes from a
strictly higher block of ticket numbers than every claim whose gap does not. Two batches, two rules.
*"801 of 823 fit the rule"* is the honest sentence, not *"all of them do"*.
