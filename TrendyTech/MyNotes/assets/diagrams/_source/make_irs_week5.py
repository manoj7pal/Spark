import json, os
OUT = "/home/claude/exc/ir5"
D = {}
def N(id, label, color="gray", **kw): return dict(id=id, label=label, color=color, **kw)
def E(a, b, label=None, **kw):
    d = {"from": a, "to": b, **kw}
    if label: d["label"] = label
    return d
def G(id, label, members, color="gray"): return dict(id=id, label=label, members=members, color=color)

D["30_df_vs_table"] = dict(title="DataFrame vs Spark Table", direction="TB",
 nodes=[N("dfd","Data\n(in executor memory)","blue"),N("dfm","Metadata / schema\n(temporary catalog)","yellow"),
        N("tbd","Data files\n(HDFS / S3 / data lake)","orange"),N("tbm","Metadata / schema\n(Hive metastore)","purple"),
        N("dfx","Gone when the\nSparkSession ends","red"),N("tbx","Persistent, shared\nacross sessions & users","green")],
 edges=[E("dfd","dfx",hidden=True),E("dfm","dfx",dashed=True),E("tbd","tbx",hidden=True),E("tbm","tbx",dashed=True)],
 groups=[G("df","DataFrame (temporary)",["dfd","dfm","dfx"],"blue"),G("tb","Spark table (persistent)",["tbd","tbm","tbx"],"orange")],
 note="Both = data + schema. That schema is what lets Spark optimize - plain RDDs have none.")

D["31_catalyst_pipeline"] = dict(title="How a DataFrame / SQL query is executed (Catalyst)", direction="TB",
 nodes=[N("code","DataFrame code / SQL query","blue"),N("ul","Unresolved logical plan","gray"),
        N("cat","Catalog\n(table & column names)","purple"),N("rl","Resolved logical plan","gray"),
        N("ol","Optimized logical plan\n(predicate push-down,\ncolumn pruning, ...)","green"),
        N("pp","Physical plans","gray"),N("cm","Cost model picks\nthe best plan","yellow"),N("rdd","RDD code runs on\nexecutors (Tungsten)","orange")],
 edges=[E("code","ul"),E("ul","rl","analysis"),E("cat","rl",dashed=True),E("rl","ol","Catalyst\noptimizer"),E("ol","pp"),E("pp","cm"),E("cm","rdd","code generation")],
 note="RDD lambdas skip all of this - Spark cannot look inside them, so it runs them exactly as written.")

D["32_rdd_df_ds"] = dict(title="RDD vs DataFrame vs Dataset", direction="TB",
 nodes=[N("ds","Dataset[T]\ne.g. Dataset[Employee]\ntyped - errors at COMPILE time\nScala / Java only","purple"),
        N("df","DataFrame = Dataset[Row]\ngeneric rows, named columns\ntypes checked at RUN time\nPython, Scala, Java, R","blue"),
        N("rdd","RDD\nno schema, no optimizer\nlowest level, most flexible","gray"),
        N("cat","Catalyst optimizer\n+ Tungsten engine","green")],
 edges=[E("ds","cat","optimized by"),E("df","cat","optimized by"),E("cat","rdd","compiles down to")],
 groups=[G("st","Structured APIs (unified in Spark 2.0)",["ds","df"],"blue")])

D["33_schema_options"] = dict(title="Three ways a DataFrame gets its schema", direction="TB",
 nodes=[N("src","Input file","orange"),
        N("inf","1. inferSchema = true\nSpark scans data and guesses","red"),
        N("imp","2. Implicit\nschema stored in the file\n(Parquet, ORC, Avro)","green"),
        N("exp","3. Explicit\nyou define it:\nStructType or DDL string","green"),
        N("df","DataFrame\nwith schema","blue")],
 edges=[E("src","inf"),E("src","imp"),E("src","exp"),E("inf","df","extra job,\nmay guess wrong",color="red"),E("imp","df","free"),E("exp","df","fast + reliable")],
 note="Production rule: use Parquet/ORC (implicit) or an explicit schema. Avoid inferSchema.")

D["34_df_sql_interop"] = dict(title="DataFrame API and Spark SQL are interchangeable", direction="LR",
 nodes=[N("df","DataFrame\norders_df","blue"),N("tv","Temp view\n\"orders\"","yellow"),N("sql","spark.sql(\n\"select ... from orders\")","purple"),
        N("res","Result =\nanother DataFrame","blue"),N("tbl","Spark table","orange")],
 edges=[E("df","tv","createOrReplaceTempView"),E("tv","sql"),E("sql","res","returns"),E("tbl","df","spark.read.table",dashed=True)],
 note="Same Catalyst optimizer, same execution engine, same performance - choose the syntax that reads best.")

D["35_managed_vs_external"] = dict(title="Managed vs External tables", direction="TB",
 nodes=[N("mm","Metadata\n(metastore)","purple"),N("md","Data files in\nwarehouse/<db>.db/<table>","orange"),N("mx","DROP TABLE:\nmetadata + DATA deleted","red"),
        N("em","Metadata\n(metastore)","purple"),N("ed","Data files at your\nLOCATION '/path'","orange"),N("ex","DROP TABLE:\nonly metadata deleted,\ndata stays","green")],
 edges=[E("mm","mx",dashed=True),E("md","mx",dashed=True),E("em","ex",dashed=True),E("ed","ex",hidden=True)],
 groups=[G("m","Managed: Spark owns data + metadata",["mm","md","mx"],"red"),G("e","External: Spark owns metadata only",["em","ed","ex"],"green")])

D["36_executor_strategies"] = dict(title="Sizing executors on one node (16 cores, 64 GB)", direction="TB",
 nodes=[N("t","16 executors\n1 core + 4 GB each","red"),N("tp","No multithreading,\n16 broadcast copies per node","gray"),
        N("f","1 executor\n16 cores + 64 GB","red"),N("fp","Poor HDFS throughput (>5 cores),\nlong GC pauses (huge heap)","gray"),
        N("b","3 executors\n5 cores + ~19 GB each","green"),N("bp","Multithreading + good HDFS\nthroughput + manageable GC","gray")],
 edges=[E("t","tp"),E("f","fp"),E("b","bp")],
 groups=[G("tg","Thin (tiny) executors",["t","tp"],"red"),G("fg","Fat executors",["f","fp"],"red"),G("bg","Balanced (recommended)",["b","bp"],"green")])

D["37_balanced_calc"] = dict(title="Balanced executor sizing: worked example (10 nodes x 16 cores x 64 GB)", direction="TB",
 nodes=[N("n","Per node: 16 cores, 64 GB","orange"),N("os","Leave 1 core + 1 GB for\nOS / Hadoop daemons\n= 15 cores, 63 GB","gray"),
        N("c","5 cores per executor\n15 / 5 = 3 executors per node","blue"),N("m","63 GB / 3 = 21 GB per executor","blue"),
        N("ov","Minus memory overhead\nmax(384 MB, ~7-10%) = ~1.5-2 GB\n= ~19 GB executor memory","yellow"),
        N("cl","10 nodes x 3 = 30 executors","green"),N("am","Minus 1 for the YARN\nApplication Master\n= 29 executors","green")],
 edges=[E("n","os"),E("os","c"),E("c","m"),E("m","ov"),E("ov","cl"),E("cl","am")],
 note="spark-submit --num-executors 29 --executor-cores 5 --executor-memory 19g")

D["38_executor_memory"] = dict(title="What one executor container holds (on YARN)", direction="TB",
 nodes=[N("res","Reserved memory\n300 MB","gray"),N("uni","Unified memory\nspark.memory.fraction = 0.6\nexecution + storage (cache)","blue"),N("usr","User memory\n(your objects, UDF data)","gray"),
        N("ovh","Memory overhead\nspark.executor.memoryOverhead\nJVM internals, Python workers,\nnative buffers","yellow"),
        N("off","Off-heap memory\nspark.memory.offHeap.size\n(only if enabled)","green")],
 edges=[E("res","uni",hidden=True),E("uni","usr",hidden=True)],
 groups=[G("heap","JVM heap = spark.executor.memory (GC-managed)",["res","uni","usr"],"blue"),G("non","Outside the heap (no GC)",["ovh","off"],"yellow")],
 note="Container size = executor.memory + memoryOverhead (+ offHeap.size if enabled)")

D["34_df_sql_interop"]["direction"]="TB"
D["38_executor_memory"]["ranksep"]=14
D["38_executor_memory"]["edges"]=[E("res","uni",hidden=True),E("uni","usr",hidden=True),E("ovh","off",hidden=True)]
D["38_executor_memory"]["groups"]=[G("heap","JVM heap = spark.executor.memory (GC-managed)",["res","uni","usr"],"blue"),G("non","Outside the heap (no GC)",["ovh","off"],"yellow"),G("ct","One executor container",["heap","non"],"gray")]
for k, v in D.items():
    json.dump(v, open(f"{OUT}/{k}.json", "w"), indent=1)
print(len(D))
