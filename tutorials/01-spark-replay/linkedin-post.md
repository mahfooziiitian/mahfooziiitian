My Spark SQL replay test passed. The bill was still twice what it should have been.

Here’s the four-row example I used to show why.

• Event A starts at 100.
• A correction replaces 100 with 80.
• A retry delivers that same 80 again.
• Event B adds 20.

The correct total is 100.

I ran three calculations in PySpark, then replayed the entire batch.

First run → Replay

• Sum every row    280 → 560
• Keep distinct rows    200 → 200
• Keep the latest revision    100 → 100

The middle result is the trap. DISTINCT removes the retry, but the original 100 and the corrected 80 are different rows. Both survive.

My fix was to rank revisions within each event using ROW_NUMBER(), keep the highest revision, then sum the charges.

One more test matters. What if revision 2 arrives with both 80 and 90? I reject the conflict before ranking. Arrival order can’t tell me which amount is right.

I now check two things separately. Does the total stay the same after a replay? And does it match the amount the customer actually owes?

How does your team handle conflicting revisions?

#DataEngineering #PySpark #SparkSQL
