# 08 · Shared Variables: Broadcast & Accumulators

> **Course:** Week 4 · **Book:** Ch 14 "Distributed Shared Variables" · [← Prev](07_Caching_and_Persistence.md) · [Index](../README.md) · [Revision →](../99_Revision/Cheat_Sheet.md)

**In one line:** **broadcast** = ship read-only data to every executor **once**; **accumulator** = let executors **add** to a value that only the driver **reads**.

---

Normally every task gets its own copy of any variable used in a function, and changes never come back to the driver. Shared variables fix both problems.

| | Broadcast | Accumulator |
|---|---|---|
| Direction | Driver → executors | Executors → driver |
| Executors can | **Read** only | **Add** only |
| Copies | **One per executor** (not one per task) | **One** value on the driver |
| Typical use | Lookup tables, small join tables, stop-word lists | Counters and sums: bad records, blank lines |

## 1. Broadcast variables

![Broadcast variable](../assets/diagrams/26_broadcast_variable.png)
<sub>✏️ [edit](../assets/diagrams/26_broadcast_variable.excalidraw)</sub>

```python
boring = {"the", "a", "is", "of"}
bc = sc.broadcast(boring)                              # create on the driver
clean = words.filter(lambda w: w not in bc.value)      # read with .value
```

> ⚠️ **Syntax fix:** `.value` is a **property**, not a method. For a dict use `bc.value[key]` or `bc.value.get(key)`, **not** `bc.value(key)`.

> 📘 **Book insight (Ch 14):** without broadcasting, a variable referenced in a closure is serialized and **sent with every single task**. With thousands of tasks, a 50 MB lookup table means gigabytes of network traffic. A broadcast is sent **once per executor** and cached there, then reused by every task and across actions.

## 2. Broadcast join (map-side join) ⭐

![Broadcast join](../assets/diagrams/27_broadcast_join.png)
<sub>✏️ [edit](../assets/diagrams/27_broadcast_join.excalidraw)</sub>

- **Normal join:** both sides are shuffled so matching keys meet. Wide, new stage, expensive.
- **Broadcast join:** copy the **small** table to every executor and join with a simple `map` lookup. **No shuffle**. Same idea as Hive's map-side join.

```python
customers = dict(customers_rdd.collect())          # small → {cust_id: name}
bc_cust = sc.broadcast(customers)
joined = orders_rdd.map(lambda o: (o[0], o[2], bc_cust.value.get(o[2])))
```

> 💡 With DataFrames Spark does this **automatically** for tables under `spark.sql.autoBroadcastJoinThreshold` (10 MB default), or when you force it with `broadcast(df)`.

## 3. Accumulators

![Accumulator](../assets/diagrams/28_accumulator.png)
<sub>✏️ [edit](../assets/diagrams/28_accumulator.excalidraw)</sub>

```python
blank_lines = sc.accumulator(0)

def check(line):
    if line.strip() == "":
        blank_lines.add(1)

rdd.foreach(check)            # foreach is an ACTION
print(blank_lines.value)      # read on the driver only
```

> 📘 **Book insight (Ch 14), the exactly-once rule:** Spark guarantees each task updates an accumulator **exactly once only inside actions**. Inside **transformations** (e.g. `map`), a task that is retried, re-run by speculative execution, or recomputed for a second action **adds again**, so the count can be inflated. Use accumulators in `foreach`, or treat transformation-side counts as approximate. In Scala/Java you can also give an accumulator a **name** so it appears in the Spark UI.

## ✅ Key takeaways
- Broadcast = read-only, **once per executor** → use it for lookups and small-table joins.
- Broadcast join removes the shuffle entirely when one side is small.
- Accumulators: executors add, the driver reads; reliable only when updated inside **actions**.
