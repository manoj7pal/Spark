import json, os
OUT = "/home/claude/exc/ir"
os.makedirs(OUT, exist_ok=True)
D = {}
def N(id, label, color="gray", **kw): return dict(id=id, label=label, color=color, **kw)
def E(a, b, label=None, **kw):
    d = {"from": a, "to": b, **kw}
    if label: d["label"] = label
    return d
def G(id, label, members, color="gray"): return dict(id=id, label=label, members=members, color=color)

D["00_big_picture"] = dict(title="The Big Picture: Hadoop to Spark", direction="LR",
 nodes=[N("p1","Where do I STORE\nhuge data?"),N("p2","How do I PROCESS\nit fast?"),N("p3","Who MANAGES\nCPU & RAM?"),
        N("h1","HDFS\ndistributed storage","orange"),N("h2","MapReduce\ndistributed compute","green"),N("h3","YARN\nresource manager","purple"),
        N("m1","HDFS / S3 /\nADLS / GCS","orange"),N("m2","Apache Spark","green"),N("m3","YARN / Kubernetes /\nMesos / Standalone","purple")],
 edges=[E("p1","h1"),E("h1","m1"),E("p2","h2"),E("h2","m2","replaced by"),E("p3","h3"),E("h3","m3")],
 groups=[G("g1","Problems",["p1","p2","p3"]),G("g2","Hadoop answer",["h1","h2","h3"],"yellow"),G("g3","Modern answer",["m1","m2","m3"],"green")])

D["01_de_workflow"] = dict(title="Stages of a Data Pipeline", direction="LR",
 nodes=[N("a","1. Sources\nDBs, APIs, logs, IoT","gray"),N("b","2. Ingestion\nbatch / streaming","yellow"),
        N("c","3. Storage\nData Lake / DWH","orange"),N("d","4. Processing\nSpark, dbt, SQL","green"),N("e","5. Serving\nBI, ML, APIs","blue")],
 edges=[E("a","b"),E("b","c"),E("c","d"),E("d","e")])

D["02_hdfs_architecture"] = dict(title="HDFS: Master / Slave Architecture", direction="TB",
 nodes=[N("c","Client","blue"),N("nn","NameNode (Master)\nstores METADATA\n= block mapping info","purple"),
        N("d1","DN1\nB1  B3","orange"),N("d2","DN2\nB2","orange"),N("d3","DN3\nB1  B2","orange"),N("d4","DN4\nB3  B4","orange")],
 edges=[E("c","nn","1. where is file1?"),E("nn","d1","heartbeat every 3s",dashed=True,both=True,noHead=True),
        E("c","d1","3. read blocks directly"),E("c","d3"),E("c","d4")],
 groups=[G("dn","DataNodes (Slaves) store the ACTUAL data",["d1","d2","d3","d4"],"orange")],
 note="2. NameNode replies: file1 = B1 (DN1, DN3), B3 (DN1, DN4) ...   Data never flows through the NameNode.")

D["03_block_size"] = dict(title="Block Size Trade-off: why 128 MB?", direction="LR",
 nodes=[N("s","Block size\ntoo SMALL","red"),N("s1","Many blocks"),N("s2","Huge metadata\nNameNode overburdened","red"),
        N("l","Block size\ntoo LARGE","red"),N("l1","Few blocks"),N("l2","Little parallelism\ncluster under-utilized","red"),
        N("b","Balance point\n= 128 MB","green")],
 edges=[E("s","s1"),E("s1","s2"),E("l","l1"),E("l1","l2"),E("s2","b"),E("l2","b")])

D["04_checkpointing"] = dict(title="Checkpointing: FsImage + Edit Logs", direction="LR",
 nodes=[N("nn","Active\nNameNode","purple"),N("ed","Edit Logs\n(every change, like a WAL)","yellow"),
        N("fs","FsImage\n(snapshot)","orange"),N("snn","Secondary / Standby NN\nMERGE = checkpointing","green"),
        N("nfs","NEW FsImage\n(latest state)","orange"),N("fl","Old Edit Logs\nflushed","gray")],
 edges=[E("nn","ed","1. writes changes"),E("ed","snn","2. fetch"),E("fs","snn","2. fetch"),E("snn","nfs","3. upload"),E("snn","fl","4.",dashed=True)],
 groups=[G("sh","Shared storage",["ed","fs"],"yellow")],
 note="Default period: every 1 hour OR after 1 million transactions (whichever comes first).")

D["05_namenode_ha"] = dict(title="NameNode High Availability: Quorum Journal Nodes", direction="LR",
 nodes=[N("ann","Active NN","purple"),N("j1","JournalNode 1","yellow"),N("j2","JournalNode 2","yellow"),N("j3","JournalNode 3","yellow"),
        N("sbn","Standby NN\nreads edits, stays in sync,\ndoes checkpointing","green"),N("zk","ZooKeeper\ndetects failure","gray"),N("dn","DataNodes","orange")],
 edges=[E("ann","j1","writes edits"),E("ann","j2"),E("ann","j3"),E("j1","sbn"),E("j2","sbn"),E("j3","sbn"),
        E("zk","sbn","auto failover",dashed=True),E("dn","ann","heartbeats"),E("dn","sbn","heartbeats")],
 groups=[G("q","Quorum (odd number)",["j1","j2","j3"],"yellow")],
 note="An edit is committed when a MAJORITY of Journal Nodes confirm it. Only ONE NameNode is active at a time.")

D["06_federation"] = dict(title="NameNode Federation (Scalability)", direction="TB",
 nodes=[N("n1","NameNode 1\nnamespace /sales","purple"),N("n2","NameNode 2\nnamespace /hr","purple"),N("n3","NameNode 3\nnamespace /logs","purple"),
        N("d1","DN1","orange"),N("d2","DN2","orange"),N("d3","DN3","orange"),N("d4","DN4","orange")],
 edges=[E("n1","d1"),E("n1","d2"),E("n2","d2"),E("n2","d3"),E("n3","d3"),E("n3","d4"),E("n1","d4",dashed=True),E("n2","d1",dashed=True)],
 groups=[G("p","Shared pool of DataNodes",["d1","d2","d3","d4"],"orange")],
 note="Each NameNode owns PART of the namespace (all active), so metadata is split across several machines.")

D["07_rack_awareness"] = dict(title="Rack Awareness: default replica placement", direction="LR",
 nodes=[N("w","Client writes\nblock B1","blue"),N("r1a","Node A\nReplica 1 (writer's node)","green"),N("r1b","Node B"),
        N("r2a","Node C\nReplica 2","green"),N("r2b","Node D\nReplica 3","green")],
 edges=[E("w","r1a","1"),E("r1a","r2a","2. one cross-rack copy"),E("r2a","r2b","3. same rack, cheap")],
 groups=[G("rk1","Rack 1",["r1a","r1b"],"blue"),G("rk2","Rack 2",["r2a","r2b"],"purple")],
 note="Balanced approach: 2 copies on one rack + 1 on another. Survives a whole-rack failure with only ONE cross-rack transfer.")

D["08_erasure_coding"] = dict(title="Replication vs Erasure Coding (Hadoop 3)", direction="TB",
 nodes=[N("rd","6 data blocks","orange"),N("rr","x3 replicas\n= 18 blocks stored\noverhead 200%","red"),
        N("ed","6 data blocks","orange"),N("ep","+ 3 parity blocks\n= 9 blocks stored\noverhead 50%","green"),
        N("er","survives loss of\nany 3 blocks","green")],
 edges=[E("rd","rr"),E("ed","ep","RS-6-3"),E("ep","er")],
 groups=[G("a","Replication (hot data)",["rd","rr"],"red"),G("b","Erasure Coding (cold data)",["ed","ep","er"],"green")])

D["09_yarn_job_flow"] = dict(title="How a job runs on YARN (Hadoop v2)", direction="LR",
 nodes=[N("c","Client","blue"),N("rm","Resource Manager\n(scheduling)","purple"),
        N("am","Application Master\n(monitoring, 1 per app)","green"),N("t1","Task 1","yellow"),N("t2","Task 2","yellow"),N("tn","Task n","yellow")],
 edges=[E("c","rm","1. run app"),E("rm","am","2. start AM\nin a container"),E("am","rm","3. negotiate\nresources"),
        E("am","t1","4. launch tasks"),E("am","t2"),E("am","tn")],
 groups=[G("nm1","Node Manager 1 (container)",["am"],"green"),G("nm2","Node Managers 2..n (containers)",["t1","t2","tn"],"yellow")],
 note="Container = a bundle of memory + CPU.  v1: 1 JobTracker for ALL jobs.  v2: RM schedules, 1 AM per job monitors, NMs execute.")

D["10_mapreduce_flow"] = dict(title="MapReduce: full flow", direction="LR",
 nodes=[N("rr","Record Reader\nblock -> (k,v)","orange"),N("m","Mapper","green"),N("p","Partitioner\nhash(key) % reducers","yellow"),
        N("cb","Combiner\nlocal mini-reduce","green"),N("sh","Shuffle\nmove data over network","red"),N("st","Sort\ngroup same keys","yellow"),
        N("rd","Reducer\nfinal aggregation","blue"),N("o","HDFS output\n_SUCCESS + part-r-00000","orange")],
 edges=[E("rr","m"),E("m","p"),E("p","cb"),E("cb","sh"),E("sh","st"),E("st","rd"),E("rd","o")],
 groups=[G("mp","MAP PHASE (parallel, on each DataNode)",["rr","m","p","cb"],"green"),G("rp","REDUCE PHASE",["sh","st","rd"],"blue")],
 note="Example: map output (hi,1) (hi,1) (hello,1)  ->  after sort: (hi,[1,1]) (hello,[1])  ->  reduce: (hi,2) (hello,1)")

D["11_mr_vs_spark_io"] = dict(title="Disk I/O: MapReduce chain vs Spark", direction="LR",
 nodes=[N("d1","HDFS","orange"),N("j1","MR job 1","green"),N("d2","HDFS","orange"),N("j2","MR job 2","green"),N("d3","HDFS","orange"),N("j3","MR job n","green"),N("d4","HDFS","orange"),
        N("s1","HDFS","orange"),N("r1","RDD1\n(in RAM)","blue"),N("r2","RDD2\n(in RAM)","blue"),N("r3","RDD3\n(in RAM)","blue"),N("s2","HDFS","orange")],
 edges=[E("d1","j1","read"),E("j1","d2","write"),E("d2","j2","read"),E("j2","d3","write"),E("d3","j3","read"),E("j3","d4","write"),
        E("s1","r1","read once"),E("r1","r2"),E("r2","r3"),E("r3","s2","write once")],
 groups=[G("mr","MapReduce: n jobs = 2n disk I/Os",["d1","j1","d2","j2","d3","j3","d4"],"red"),G("sp","Spark: about 2 disk I/Os",["s1","r1","r2","r3","s2"],"green")])

D["12_spark_partners"] = dict(title="Spark is a plug-and-play compute engine", direction="TB",
 nodes=[N("s","Apache Spark\n(compute engine only)","green"),N("st","1. Storage\nLocal FS, HDFS, S3,\nADLS Gen2, GCS","orange"),
        N("rm","2. Resource Manager\nYARN, Kubernetes,\nMesos, Standalone","purple")],
 edges=[E("s","st","needs"),E("s","rm","needs")])

D["13_spark_api_layers"] = dict(title="Spark API layers", direction="TB",
 nodes=[N("sql","Spark SQL /\nDataFrames","blue"),N("ss","Structured\nStreaming","blue"),N("ml","MLlib","blue"),N("gx","GraphX","blue"),
        N("core","Spark Core API = RDDs\n(hardest, most flexible)","green")],
 edges=[E("sql","core","compiles to"),E("ss","core"),E("ml","core"),E("gx","core")],
 groups=[G("hi","Higher-level (structured) APIs: easier, less flexible",["sql","ss","ml","gx"],"blue")])

D["14_block_to_partition"] = dict(title="HDFS block <-> RDD partition (1:1)", direction="LR",
 nodes=[N("b1","Block 1","orange"),N("b2","Block 2","orange"),N("b3","Block 3","orange"),N("b4","Block 4","orange"),
        N("p1","Partition 1","blue"),N("p2","Partition 2","blue"),N("p3","Partition 3","blue"),N("p4","Partition 4","blue")],
 edges=[E("b1","p1","load"),E("b2","p2"),E("b3","p3"),E("b4","p4")],
 groups=[G("h","HDFS file (on DISK)",["b1","b2","b3","b4"],"orange"),G("r","One RDD (in RAM across executors)",["p1","p2","p3","p4"],"blue")])

D["15_rdd_dag"] = dict(title="Lazy transformations build a DAG; an action runs it", direction="LR",
 nodes=[N("a","sc.textFile()\nrdd1","orange"),N("b","map()\nrdd2","green"),N("c","filter()\nrdd3","green"),N("d","collect()\nACTION","red")],
 edges=[E("a","b","lazy"),E("b","c","lazy"),E("c","d","triggers ALL")],
 note="Transformations only add nodes to the DAG (execution plan). Nothing runs until an ACTION is called.")

D["16_lineage_recovery"] = dict(title="Resilience: lineage + immutability", direction="LR",
 nodes=[N("f","HDFS file","orange"),N("r1","rdd1\ntextFile","blue"),N("r2","rdd2\nmap","blue"),N("r3","rdd3\nfilter","blue"),
        N("x","Partition P3 lost\n(node died)","red"),N("rc","Recompute ONLY P3:\nread block 3 -> map -> filter","green")],
 edges=[E("f","r1"),E("r1","r2"),E("r2","r3"),E("r3","x",dashed=True),E("x","rc","replay lineage")],
 note="HDFS = fault tolerance by REPLICATION (copies).  Spark = fault tolerance by RECOMPUTATION (lineage).")

D["17_driver_executors"] = dict(title="Spark application: Driver + Executors", direction="LR",
 nodes=[N("d","DRIVER (master)\nanalyze code, build DAG,\nsplit into tasks,\nschedule + monitor","purple"),
        N("e1","Executor 1\nruns tasks,\ncaches partitions","green"),N("e2","Executor 2","green"),N("e3","Executor n","green")],
 edges=[E("d","e1","tasks"),E("d","e2"),E("d","e3")],
 groups=[G("c","Cluster (worker nodes)",["e1","e2","e3"],"green")],
 note="One Driver + a bunch of Executors per application.")

D["18_deploy_modes"] = dict(title="Where does the Driver live? Client vs Cluster mode", direction="TB",
 nodes=[N("cd","Driver","purple"),N("ce1","Executor","green"),N("ce2","Executor","green"),
        N("kd","Driver\n(inside YARN App Master)","purple"),N("ke1","Executor","green"),N("ke2","Executor","green")],
 edges=[E("cd","ce1"),E("cd","ce2"),E("kd","ke1"),E("kd","ke2")],
 groups=[G("cm","Client mode (dev / notebooks)",["cd","ce1","ce2"],"blue"),G("cl","Cluster mode (production)",["kd","ke1","ke2"],"green")],
 note="Client mode: Driver on your gateway/edge machine.  Cluster mode: Driver on the cluster.  Executors ALWAYS run on the cluster.\nLocal mode: Driver + executors in one JVM on one machine (no cluster).")

D["19_spark_yarn_client"] = dict(title="Spark on YARN: Client mode, step by step", direction="LR",
 nodes=[N("cl","Client machine\nspark-shell / notebook\nSparkSession + DRIVER","blue"),N("rm","YARN\nResource Manager","purple"),
        N("am","Application Master\n(container on a Node Manager)","yellow"),N("e1","Executor 1\n(container)","green"),N("e2","Executor n\n(container)","green")],
 edges=[E("cl","rm","1-2. submit"),E("rm","am","3. launch AM"),E("am","rm","4. negotiate\ncontainers"),
        E("am","e1","5-6. launch\nexecutors"),E("am","e2"),E("cl","e1","7. Driver <-> Executors\ntalk DIRECTLY",both=True,color="purple"),E("cl","e2",both=True,color="purple")],
 groups=[G("y","YARN cluster",["rm","am","e1","e2"],"purple")],
 note="Cluster mode differs in ONE way: the Driver runs inside the Application Master instead of on the client.")

D["20_narrow_vs_wide"] = dict(title="Narrow vs Wide transformations", direction="LR",
 nodes=[N("a1","P1"),N("a2","P2"),N("a3","P3"),N("b1","P1'","green"),N("b2","P2'","green"),N("b3","P3'","green"),
        N("c1","P1"),N("c2","P2"),N("c3","P3"),N("d1","P1'","red"),N("d2","P2'","red")],
 edges=[E("a1","b1"),E("a2","b2"),E("a3","b3"),
        E("c1","d1"),E("c1","d2"),E("c2","d1"),E("c2","d2"),E("c3","d1"),E("c3","d2")],
 groups=[G("n","NARROW: no shuffle (map, filter, flatMap)",["a1","a2","a3","b1","b2","b3"],"green"),
         G("w","WIDE: SHUFFLE (reduceByKey, groupByKey, join)",["c1","c2","c3","d1","d2"],"red")],
 ranksep=110)

D["21_job_stage_task"] = dict(title="Job -> Stage -> Task", direction="TB",
 nodes=[N("app","Application","purple"),N("j1","Job 1\n(one per ACTION)","blue"),N("j2","Job 2","blue"),
        N("s1","Stage 1\n(cut at shuffles)","yellow"),N("s2","Stage 2","yellow"),
        N("t1","Task\n(1 per partition)","green"),N("t2","Task","green"),N("t3","Task","green"),N("t4","Task","green"),N("t5","Task","green")],
 edges=[E("app","j1"),E("app","j2"),E("j1","s1"),E("j1","s2"),E("s1","t1"),E("s1","t2"),E("s1","t3"),E("s2","t4"),E("s2","t5")],
 note="Jobs = no. of actions     Stages = no. of wide transformations + 1     Tasks = no. of partitions (per stage)")

D["22_stages_wordcount"] = dict(title="Word count = 2 stages, 1 shuffle", direction="LR",
 nodes=[N("a","textFile","orange"),N("b","flatMap","green"),N("c","map\n(word, 1)","green"),N("d","reduceByKey","red"),N("e","collect /\nsaveAsTextFile","blue")],
 edges=[E("a","b"),E("b","c"),E("c","d","SHUFFLE\n(written to disk)",color="red"),E("d","e")],
 groups=[G("s1","Stage 1: ShuffleMapStage (narrow, pipelined)",["a","b","c"],"green"),G("s2","Stage 2: ResultStage",["d","e"],"blue")])

D["23_rbk_vs_gbk"] = dict(title="reduceByKey vs groupByKey", direction="LR",
 nodes=[N("r1","Node 1\n(a,1) (a,1) (b,1)"),N("r1c","local combine\n(a,2) (b,1)","green"),
        N("r2","Node 2\n(a,1) (b,1) (b,1)"),N("r2c","local combine\n(a,1) (b,2)","green"),
        N("rs","shuffle 4 records\n-> (a,3) (b,3)","green"),
        N("g1","Node 1\n(a,1) (a,1) (b,1)"),N("g2","Node 2\n(a,1) (b,1) (b,1)"),
        N("gs","shuffle ALL 6 records\n-> (a,[1,1,1]) (b,[1,1,1])","red")],
 edges=[E("r1","r1c"),E("r2","r2c"),E("r1c","rs"),E("r2c","rs"),E("g1","gs"),E("g2","gs")],
 groups=[G("rb","reduceByKey: combine BEFORE shuffle (prefer)",["r1","r1c","r2","r2c","rs"],"green"),
         G("gb","groupByKey: shuffle EVERYTHING (OOM risk)",["g1","g2","gs"],"red")])

D["24_repartition_vs_coalesce"] = dict(title="repartition() vs coalesce()", direction="LR",
 nodes=[N("a","P1"),N("b","P2"),N("c","P3"),N("d","P4"),N("x","new P1","red"),N("y","new P2","red"),
        N("e","P1"),N("f","P2"),N("g","P3"),N("h","P4"),N("u","new P1","green"),N("v","new P2","green")],
 edges=[E("a","x"),E("a","y"),E("b","x"),E("b","y"),E("c","x"),E("c","y"),E("d","x"),E("d","y"),
        E("e","u"),E("f","u"),E("g","v"),E("h","v")],
 groups=[G("r","repartition(2): FULL shuffle, even sizes (wide)",["a","b","c","d","x","y"],"red"),
         G("co","coalesce(2): merge locally, no full shuffle (narrow)",["e","f","g","h","u","v"],"green")],
 ranksep=110)

D["25_cache_flow"] = dict(title="Why cache? Reuse across actions", direction="LR",
 nodes=[N("a","rdd1\n(from HDFS)","orange"),N("b","rdd2 = expensive\nmap / filter\n.cache()","yellow"),
        N("c","Action 1: count()\ncomputes rdd2 AND stores it","blue"),N("d","Action 2: take(5)\nreads rdd2 from cache: FAST","green")],
 edges=[E("a","b"),E("b","c","1st time"),E("b","d","reuse")],
 note="Without cache, every action re-runs the DAG from the beginning (only shuffle files are reused automatically).")

D["26_broadcast_variable"] = dict(title="Broadcast variable: read-only copy per executor", direction="LR",
 nodes=[N("d","Driver\nbc = sc.broadcast(b)","purple"),
        N("w1","Executor 1\n[b] tasks 1..n","green"),N("w2","Executor 2\n[b] tasks 1..n","green"),N("w3","Executor 3\n[b] tasks 1..n","green")],
 edges=[E("d","w1","sent once"),E("d","w2"),E("d","w3")],
 groups=[G("c","Worker nodes",["w1","w2","w3"],"green")],
 note="Read it with bc.value  (a property, not a method).")

D["27_broadcast_join"] = dict(title="Normal join vs Broadcast join", direction="LR",
 nodes=[N("o","orders 1 GB\nP1..P9 on DN1-DN4","orange"),N("c","customers 200 MB\nP1, P2","yellow"),N("sh","SHUFFLE both\nsides over network","red"),N("j","join","red"),
        N("c2","small table\ncustomers","yellow"),N("n1","DN1: orders P1,P2\n+ customers","green"),N("n2","DN2: orders P3,P4\n+ customers","green"),
        N("n3","DN3: orders P5,P6\n+ customers","green"),N("n4","DN4: orders P7..P9\n+ customers","green")],
 edges=[E("o","sh"),E("c","sh"),E("sh","j"),E("c2","n1","copied once"),E("c2","n2"),E("c2","n3"),E("c2","n4")],
 groups=[G("nj","Normal join: wide, new stage",["o","c","sh","j"],"red"),G("bj","Broadcast join: map-side lookup, NO shuffle",["c2","n1","n2","n3","n4"],"green")])

D["28_accumulator"] = dict(title="Accumulator: executors ADD, driver READS", direction="LR",
 nodes=[N("e1","Executor 1\ncount += 1","green"),N("e2","Executor 2\ncount += 2","green"),N("e3","Executor 3\ncount += 1","green"),N("e4","Executor 4\ncount += 0","green"),
        N("a","Driver\nACCUMULATOR\ncount = 4","purple")],
 edges=[E("e1","a"),E("e2","a"),E("e3","a"),E("e4","a")],
 note="Update accumulators inside ACTIONS (e.g. foreach) - in transformations, retried tasks can double-count.")

D["29_cheat_sheet"] = dict(title="One-page summary", direction="LR",
 nodes=[N("a1","Blocks 128 MB,\nreplication 3","orange"),N("a2","NN = metadata,\nDN = data","orange"),N("a3","FsImage + EditLogs\n-> checkpointing","orange"),N("a4","HA = JournalNode quorum\nScale = Federation","orange"),
        N("b1","RM = scheduling","purple"),N("b2","AM = monitoring\n(1 per app)","purple"),N("b3","NM = execution\n(containers)","purple"),
        N("c1","Driver + Executors","green"),N("c2","RDD = DIIR\nlazy transformations,\nactions","green"),N("c3","Jobs = actions\nStages = wide + 1\nTasks = partitions","green"),N("c4","cache / persist\nbroadcast / accumulator","green")],
 edges=[E("a4","c1","storage for"),E("b3","c1","resources for")],
 groups=[G("h","HDFS",["a1","a2","a3","a4"],"orange"),G("y","YARN",["b1","b2","b3"],"purple"),G("s","Spark",["c1","c2","c3","c4"],"green")])


D["02_hdfs_architecture"] = dict(title="HDFS: Master / Slave Architecture", direction="TB",
 nodes=[N("c","Client","blue"),N("nn","NameNode (Master)\nstores METADATA\n= block mapping info","purple"),
        N("d1","DN1\nB1  B3","orange"),N("d2","DN2\nB2","orange"),N("d3","DN3\nB1  B2","orange"),N("d4","DN4\nB3  B4","orange")],
 edges=[E("c","nn","1. where is file1?\n2. B1 on DN1, DN3 ...",both=True),
        E("nn","d1",dashed=True,back=True),E("nn","d2","heartbeats\nevery 3 s",dashed=True,back=True),E("nn","d3",dashed=True,back=True),E("nn","d4",dashed=True,back=True)],
 groups=[G("dn","DataNodes (Slaves) store the ACTUAL data",["d1","d2","d3","d4"],"orange")],
 note="3. The client then reads/writes the blocks DIRECTLY on the DataNodes.\n   Data never flows through the NameNode.")
D["05_namenode_ha"] = dict(title="NameNode High Availability: Quorum Journal Nodes", direction="LR",
 nodes=[N("ann","Active NN","purple"),N("j1","JournalNode 1","yellow"),N("j2","JournalNode 2","yellow"),N("j3","JournalNode 3","yellow"),
        N("sbn","Standby NN\nreads edits, stays in sync,\ndoes checkpointing","green"),N("zk","ZooKeeper\ndetects failure","gray")],
 edges=[E("ann","j1","writes edits"),E("ann","j2"),E("ann","j3"),E("j1","sbn"),E("j2","sbn","reads edits"),E("j3","sbn"),
        E("zk","sbn","auto failover",dashed=True)],
 groups=[G("q","Quorum (odd number)",["j1","j2","j3"],"yellow")],
 note="An edit is committed when a MAJORITY of Journal Nodes confirm it.\nDataNodes send heartbeats to BOTH NameNodes. Only ONE NameNode is active at a time.")
D["06_federation"] = dict(title="NameNode Federation (Scalability)", direction="TB",
 nodes=[N("n1","NameNode 1\nnamespace /sales","purple"),N("n2","NameNode 2\nnamespace /hr","purple"),N("n3","NameNode 3\nnamespace /logs","purple"),
        N("p","Shared pool of DataNodes\nDN1   DN2   DN3   DN4  ...","orange",minWidth=520)],
 edges=[E("n1","p"),E("n2","p"),E("n3","p")],
 note="Each NameNode owns PART of the namespace (all active), so metadata is split across machines.")
D["08_erasure_coding"]["direction"]="LR"
D["10_mapreduce_flow"]["direction"]="TB"
D["11_mr_vs_spark_io"]["direction"]="TB"; D["11_mr_vs_spark_io"]["nodesep"]=170
D["11_mr_vs_spark_io"]["groups"]=[G("mr","MapReduce: 2n disk I/Os",["d1","j1","d2","j2","d3","j3","d4"],"red"),G("sp","Spark: ~2 disk I/Os",["s1","r1","r2","r3","s2"],"green")]
D["16_lineage_recovery"]["direction"]="TB"
D["22_stages_wordcount"]["direction"]="TB"
D["19_spark_yarn_client"] = dict(title="Spark on YARN: Client mode, step by step", direction="TB",
 nodes=[N("cl","Client machine\nspark-shell / notebook\nSparkSession + DRIVER","blue"),N("rm","YARN\nResource Manager","purple"),
        N("am","Application Master\n(container on a Node Manager)","yellow"),N("e1","Executor 1\n(container)","green"),N("e2","Executor 2\n(container)","green"),N("e3","Executor n\n(container)","green")],
 edges=[E("cl","rm","1-2. submit job"),E("rm","am","3. launch AM"),E("am","rm","4. negotiate containers",dashed=True),
        E("am","e1","5-6. launch executors"),E("am","e2"),E("am","e3"),E("cl","e1","7. Driver <-> Executors\ntalk DIRECTLY",both=True,color="purple",dashed=True)],
 groups=[G("y","YARN cluster",["rm","am","e1","e2","e3"],"purple")],
 note="Cluster mode differs in ONE way: the Driver runs inside the Application Master instead of on the client.")
D["29_cheat_sheet"] = dict(title="One-page summary", direction="TB",
 nodes=[N("a1","Blocks 128 MB,\nreplication 3","orange"),N("a2","NN = metadata,\nDN = data","orange"),N("a3","FsImage + EditLogs\n-> checkpointing","orange"),N("a4","HA = JournalNode quorum\nScale = Federation","orange"),
        N("b1","RM = scheduling","purple"),N("b2","AM = monitoring\n(1 per app)","purple"),N("b3","NM = execution\n(containers)","purple"),
        N("c1","Driver + Executors","green"),N("c2","RDD = DIIR\nlazy transformations,\nactions","green"),N("c3","Jobs = actions\nStages = wide + 1\nTasks = partitions","green"),N("c4","cache / persist\nbroadcast / accumulator","green")],
 edges=[E("a1","a2",hidden=True),E("a2","a3",hidden=True),E("a3","a4",hidden=True),E("b1","b2",hidden=True),E("b2","b3",hidden=True),
        E("c1","c2",hidden=True),E("c2","c3",hidden=True),E("c3","c4",hidden=True)],
 groups=[G("h","HDFS (storage)",["a1","a2","a3","a4"],"orange"),G("y","YARN (resources)",["b1","b2","b3"],"purple"),G("s","Spark (compute)",["c1","c2","c3","c4"],"green")])
D["04_checkpointing"]["direction"]="TB"
D["07_rack_awareness"]["direction"]="TB"
D["09_yarn_job_flow"]["direction"]="TB"
D["29_cheat_sheet"]["ranksep"]=18
D["15_rdd_dag"]["nodesep"]=40
for k, v in D.items():
    json.dump(v, open(f"{OUT}/{k}.json", "w"), indent=1)
print(len(D), "IR files")
