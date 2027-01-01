# Scoring Evaluation and Queue Capacity Recommendation



## 1. Evaluation Summary



The frozen scoring rules were evaluated on the final three event dates (September 16–18, 2022). The evaluation contained 80 transactions, of which 49 were labelled as laundering.



| Metric | Top 20 | Top 50 |

|---|---:|---:|

| Transactions selected | 51 | 80 |

| True positives | 33 | 49 |

| False positives | 18 | 31 |

| False negatives | 16 | 0 |

| Precision | 64.71% | 61.25% |

| Recall | 67.35% | 100% |



## 2. Queue Capacity Recommendation



Top 20 provides a smaller and more selective review queue, achieving higher precision and fewer false positives. However, it misses some transactions labelled as laundering.



Top 50 captures all labelled laundering transactions in this evaluation, but produces more false positives and requires analysts to review more transactions.



**Recommendation:** Retain Top 50 as the operational queue capacity because identifying potentially suspicious transactions is important in AML monitoring. Top 20 can be considered when analyst capacity is limited and prioritization is necessary.



An important limitation is that the evaluation contained fewer than 50 transactions on each date (46, 23, and 11). Therefore, Top 50 selected every available transaction. Its 100% recall should not be interpreted as evidence of perfect detection or assumed performance on larger daily datasets.



## 3. Example of a False Positive



One false positive was transaction `source_row_number = 4510215` on September 16, 2022.



- Suspiciousness score: 40

- Prior payments in 24 hours: 2

- New payees in 24 hours: 2

- Rapid movement signal: Not triggered

- Scoring reason: Multiple new payees in the previous 24 hours

- Actual evaluation label: 0 (not laundering)



The transaction was flagged because the account sent payments to two new payees within the previous 24 hours. However, its evaluation label indicated that it was not a laundering transaction.



This illustrates a limitation of rule-based scoring: legitimate payment activity can trigger suspiciousness signals. The system identifies unusual patterns but cannot determine the customer's actual intent from these signals alone.



## 4. Conclusion



The evaluation demonstrates a trade-off between review capacity and detection coverage. Top 20 provides higher precision, while Top 50 achieves higher recall in the evaluated sample. The scoring system provides a transparent, explainable method for prioritizing transactions, but its performance should be assessed further using a larger evaluation period.

