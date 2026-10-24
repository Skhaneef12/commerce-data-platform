# ADR 0003: Deterministic, transitive customer matching

**Status:** accepted

## Context
The same customer exists in the ERP and the CRM, often several times, with case/whitespace differences
in emails, varying phone formats, missing emails and abbreviated names. Facts from every system must
resolve to one customer.

## Decision
* **Standardize:** email lower/trim + format check; phone digits only, last 10; names letters only, upper.
* **Match rules:** R1 equal email; R2 equal phone **and** equal last name (phone alone is too weak: shared
  office numbers). This is tested with a "same phone, different person" case.
* **Transitivity:** records linked by any chain of rules form one cluster (label propagation in Spark:
  repeat "take the smallest cluster id in my group" until stable).
* **Survivorship:** names / country / segment from the ERP (trusted system of record); email / phone from
  the most recently updated record.
* **Stable ids:** `MC-E<erp id>` when the cluster contains an ERP record, else `MC-C<smallest crm id>`.

## Why not probabilistic/ML matching
Deterministic rules are explainable to the business, auditable and cheap. Fuzzy matching (e.g. Jaro-Winkler
on names + blocking) is the next step if match rates are too low; the crosswalk design doesn't change.

## Consequences
* Full recompute each run (simple and correct when one record merges two clusters); fine up to tens of
  millions of records. Beyond that, move to incremental matching on changed records only.
