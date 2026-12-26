import json
D={}
D["55_partitionby_layout"]={"title":"partitionBy('order_status'): one folder per value","direction":"TB",
 "nodes":[
  {"id":"df","label":"orders_df\n9 partitions (1.1 GB)\nrows of every status in each partition","color":"gray"},
  {"id":"w","label":".write.partitionBy('order_status')\n.option('path', ...).save()","color":"purple"},
  {"id":"c","label":"order_status=CLOSED/\n9 files\n(column removed from files)","color":"teal"},
  {"id":"p","label":"order_status=PENDING/\n9 files","color":"teal"},
  {"id":"m","label":"... 9 folders\n(one per distinct value)","color":"teal"}],
 "edges":[{"from":"df","to":"w"},{"from":"w","to":"c"},{"from":"w","to":"p"},{"from":"w","to":"m"}],
 "note":"Files per folder = number of DataFrame partitions holding that value (here 9).\ndf.repartition('order_status') before writing -> 1 file per folder."}
D["56_partition_pruning"]={"title":"Partition pruning works on any partition key","direction":"TB",
 "nodes":[
  {"id":"q","label":"WHERE city = 'Portland'\nPartitionFilters: [city = Portland]","color":"purple"},
  {"id":"ca","label":"state=CA/city=LA\nskipped","color":"gray"},
  {"id":"me","label":"state=ME/city=Portland\nREAD","color":"teal"},
  {"id":"or","label":"state=OR/city=Portland\nREAD","color":"teal"},
  {"id":"ta","label":"state=TX/city=Austin\nskipped","color":"gray"},
  {"id":"td","label":"state=TX/city=Dallas\nskipped","color":"gray"}],
 "edges":[{"from":"q","to":"ca","dashed":True,"noHead":True},{"from":"q","to":"me"},{"from":"q","to":"or"},{"from":"q","to":"ta","dashed":True,"noHead":True},{"from":"q","to":"td","dashed":True,"noHead":True}],
 "note":"Each partition is registered with ALL its values (state, city), so a filter on city alone is checked against every partition.\nNo 'leftmost key' rule as in a B-tree index. Add state = 'OR' when you mean one Portland."}
D["57_bucketing_hash"]={"title":"bucketBy(4, 'customer_id'): hash decides the bucket file","direction":"LR",
 "nodes":[
  {"id":"r","label":"Rows\ncustomer_id = 1, 2, 3, ... 12435","color":"gray"},
  {"id":"h","label":"bucket = pmod(\n  murmur3_hash(customer_id), 4)","color":"purple"},
  {"id":"b0","label":"bucket 0 file","color":"teal"},
  {"id":"b1","label":"bucket 1 file\n(ids 9, 10, ...)","color":"teal"},
  {"id":"b2","label":"bucket 2 file","color":"teal"},
  {"id":"b3","label":"bucket 3 file","color":"teal"}],
 "edges":[{"from":"r","to":"h"},{"from":"h","to":"b0"},{"from":"h","to":"b1"},{"from":"h","to":"b2"},{"from":"h","to":"b3"}],
 "note":"Same value -> same bucket, every time. Not plain modulo: id 10 -> bucket 1 (10 % 4 would be 2).\nWritten with saveAsTable (managed or external). Files = write tasks x buckets."}
D["58_bucketed_join"]={"title":"Joining two tables bucketed the same way: no shuffle","direction":"LR",
 "nodes":[
  {"id":"a0","label":"orders\nbucket 0","color":"blue"},{"id":"a1","label":"orders\nbucket 1","color":"blue"},{"id":"a2","label":"orders\nbucket 2","color":"blue"},{"id":"a3","label":"orders\nbucket 3","color":"blue"},
  {"id":"j0","label":"join task 0","color":"green"},{"id":"j1","label":"join task 1","color":"green"},{"id":"j2","label":"join task 2","color":"green"},{"id":"j3","label":"join task 3","color":"green"},
  {"id":"c0","label":"customers\nbucket 0","color":"orange"},{"id":"c1","label":"customers\nbucket 1","color":"orange"},{"id":"c2","label":"customers\nbucket 2","color":"orange"},{"id":"c3","label":"customers\nbucket 3","color":"orange"}],
 "edges":[{"from":"a0","to":"j0"},{"from":"a1","to":"j1"},{"from":"a2","to":"j2"},{"from":"a3","to":"j3"},
          {"from":"c0","to":"j0","back":False},{"from":"c1","to":"j1"},{"from":"c2","to":"j2"},{"from":"c3","to":"j3"}],
 "note":"Both tables bucketed on the join key with the same bucket count -> bucket i joins bucket i, no Exchange in the plan.\nIf only one side is bucketed, the other side must still be shuffled."}
D["59_partition_bucket"]={"title":"Partitioning + bucketing: folders, then files","direction":"TB",
 "nodes":[
  {"id":"t","label":"db.orders_part_bucket\npartitionBy('order_status') + bucketBy(4, 'order_id')","color":"purple"},
  {"id":"f1","label":"order_status=CLOSED/  (folder)","color":"blue"},
  {"id":"f2","label":"order_status=COMPLETE/  (folder)","color":"blue"},
  {"id":"b1","label":"bucket files 0-3\n(per write task)","color":"teal"},
  {"id":"b2","label":"bucket files 0-3\n(per write task)","color":"teal"}],
 "edges":[{"from":"t","to":"f1"},{"from":"t","to":"f2"},{"from":"f1","to":"b1"},{"from":"f2","to":"b2"}],
 "note":"Level 1: skip folders by order_status (low cardinality). Level 2: bucket files by order_id (high cardinality, joins).\nFiles can sit inside folders, never folders inside files."}
D["60_execution_waves"]={"title":"81 partitions on 20 cores: five waves","direction":"LR",
 "nodes":[
  {"id":"w1","label":"Wave 1\n20 tasks\n10 s","color":"teal"},
  {"id":"w2","label":"Wave 2\n20 tasks\n10 s","color":"teal"},
  {"id":"w3","label":"Wave 3\n20 tasks\n10 s","color":"teal"},
  {"id":"w4","label":"Wave 4\n20 tasks\n10 s","color":"teal"},
  {"id":"w5","label":"Wave 5\n1 task\n19 cores idle","color":"red"}],
 "edges":[{"from":"w1","to":"w2"},{"from":"w2","to":"w3"},{"from":"w3","to":"w4"},{"from":"w4","to":"w5"}],
 "note":"10.1 GB file = 81 partitions; 4 executors x 5 cores = 20 task slots; total ~48-50 s.\nFewer partitions than cores (12 on 20) wastes cores the other way. Aim for 2-3 tasks per core."}
D["61_initial_partitions"]={"title":"Initial partitions of a file read, in four steps","direction":"TB",
 "nodes":[
  {"id":"s1","label":"1. Total read size\n= file bytes + files x 4 MB (openCostInBytes)\n100 MB + 1,000 x 4 MB = 4,100 MB","color":"gray"},
  {"id":"s2","label":"2. Each core's share\n= max(4 MB, read size / defaultParallelism)\nmax(4, 4,100 / 2) = 2,050 MB","color":"purple"},
  {"id":"s3","label":"3. Partition size (maxSplitBytes)\n= min(128 MB, core share)\nmin(128, 2,050) = 128 MB","color":"purple"},
  {"id":"s4","label":"4. Partitions ~ read size / partition size\n4,100 / 128 = 32 partitions\n(each holds only ~3.2 MB of data)","color":"teal"}],
 "edges":[{"from":"s1","to":"s2"},{"from":"s2","to":"s3"},{"from":"s3","to":"s4"}],
 "note":"Example: 100 MB stored as 1,000 files, 2 cores (verified on Spark 3.5: 32 partitions). As one file it would be 2.\nNon-splittable files (gzip / snappy CSV) are always 1 partition each."}
D["62_dynamic_allocation"]={"title":"Dynamic allocation: executors follow the workload","direction":"LR",
 "nodes":[
  {"id":"a","label":"Start\nminExecutors\n(lab: 2)","color":"gray"},
  {"id":"b","label":"Tasks waiting > 1 s\nrequest +1, +2,\n+4, +8 ...","color":"blue"},
  {"id":"c","label":"Capped at\nmaxExecutors\n(lab: 10)","color":"purple"},
  {"id":"d","label":"Executor idle 60 s\nreleased back\nto YARN","color":"teal"},
  {"id":"e","label":"Back to\nminExecutors","color":"gray"}],
 "edges":[{"from":"a","to":"b"},{"from":"b","to":"c"},{"from":"c","to":"d"},{"from":"d","to":"e"}],
 "note":"Shuffle files must survive removal: external shuffle service or shuffle tracking (Spark 3 default).\nExecutors holding cached data are not released by default."}
D["63_spark_submit_flow"]={"title":"spark-submit: from script to running application","direction":"LR",
 "nodes":[
  {"id":"p","label":"prog1.py\n+ dependencies","color":"gray"},
  {"id":"s","label":"spark-submit\n--master yarn\n--deploy-mode\n--num-executors ...","color":"purple"},
  {"id":"rm","label":"YARN\nResource Manager","color":"purple"},
  {"id":"d","label":"Driver\n(gateway in client mode,\ncluster in cluster mode)","color":"blue"},
  {"id":"e","label":"Executors\nin containers","color":"green"},
  {"id":"cfg","label":"Settings precedence:\n1. code (SparkSession.config)\n2. spark-submit flags / --conf\n3. spark-defaults.conf","color":"yellow"}],
 "edges":[{"from":"p","to":"s"},{"from":"cfg","to":"s","dashed":True},{"from":"s","to":"rm"},{"from":"rm","to":"d"},{"from":"rm","to":"e"}]}
for k,v in D.items(): json.dump(v,open(f"ir9/{k}.json","w"),indent=1)
print(len(D))
