import json
D={}
D["44_yarn_job_flow"]={"title":"YARN: how an application gets its containers","direction":"TB",
 "nodes":[
  {"id":"cl","label":"Client / gateway node\nspark-submit  or  hadoop jar","color":"gray"},
  {"id":"rm","label":"Resource Manager\n(master: owns all cluster resources)","color":"purple"},
  {"id":"nn","label":"NameNode\n(where are the file's blocks?)","color":"orange"},
  {"id":"am","label":"Application Master\n(one per application;\nholds the driver in cluster mode)","color":"blue"},
  {"id":"e1","label":"Container: executor\n2 GB, 1 core","color":"green"},
  {"id":"e2","label":"Container: executor\n2 GB, 1 core","color":"green"},
  {"id":"e3","label":"Container: executor\n1 GB, 1 core","color":"green"}],
 "edges":[
  {"from":"cl","to":"rm","label":"1. submit"},
  {"from":"rm","to":"am","label":"2-3. start AM container"},
  {"from":"am","to":"nn","label":"4. block locations","dashed":True},
  {"from":"am","to":"rm","label":"5. request containers","dashed":True},
  {"from":"am","to":"e1","label":"6. launch"},
  {"from":"am","to":"e2"},
  {"from":"am","to":"e3"}],
 "groups":[
  {"id":"w1","label":"Worker node 1 (Node Manager)","members":["am","e1","e2"],"color":"blue"},
  {"id":"w2","label":"Worker node 2 (Node Manager)","members":["e3"],"color":"green"}],
 "note":"Node Managers launch and monitor the containers on their own machine.\nClient mode: the driver stays on the gateway and the AM only requests executors."}
D["45_cache_lifecycle"]={"title":"DataFrame cache is lazy and partial","direction":"LR",
 "nodes":[
  {"id":"a","label":"df2 = df.cache()\n\nnothing stored yet\n(only marked)","color":"gray"},
  {"id":"b","label":"df2.head()\n\nneeds 1 partition\n-> 1 of 9 cached","color":"yellow"},
  {"id":"c","label":"df2.count()\n\nneeds all partitions\n-> 9 of 9 cached\n(slower: also stores)","color":"orange"},
  {"id":"d","label":"df2.count() again\n\nInMemoryTableScan\nPROCESS_LOCAL, fast","color":"green"},
  {"id":"e","label":"df2.unpersist()\n\ncache freed","color":"gray"}],
 "edges":[{"from":"a","to":"b"},{"from":"b","to":"c"},{"from":"c","to":"d"},{"from":"d","to":"e"}],
 "note":"orders_1gb.csv: 1.1 GB = 9 partitions. Watch the Storage tab: 'Fraction cached' grows as actions touch partitions."}
D["46_cache_plan_match"]={"title":"Cache hit or miss? Spark compares analyzed plans","direction":"TB",
 "nodes":[
  {"id":"c","label":"CACHED\ndf.select('order_id','order_status')\n  .filter(\"order_status = 'CLOSED'\")\n  .cache()","color":"blue"},
  {"id":"h1","label":"HIT\nsame code:\nselect(...) then filter(...)","color":"green"},
  {"id":"h2","label":"HIT\nselect('order_id').filter(status)\nanalyzer re-adds order_status\n-> same inner plan","color":"green"},
  {"id":"m1","label":"MISS\nfilter(...) then select(...)\nsame rows, different plan","color":"red"},
  {"id":"h3","label":"ALWAYS HIT\ncached_df.filter('order_id > 100')\nbuilt on the cached variable","color":"teal"}],
 "edges":[{"from":"c","to":"h1"},{"from":"c","to":"h2"},{"from":"c","to":"m1","dashed":True},{"from":"c","to":"h3"}],
 "note":"Matching uses the ANALYZED logical plan (before optimization), so the order you write select/filter matters.\nBest practice: cached_df = df....cache(), then query cached_df."}
D["47_cache_invalidation"]={"title":"Three layers: files, table, cache","direction":"LR",
 "nodes":[
  {"id":"f","label":"Backend files\n(HDFS / S3 folder)","color":"orange"},
  {"id":"t","label":"Spark table\nmetadata + file list","color":"purple"},
  {"id":"c","label":"Cache\n(executor memory / disk)","color":"green"},
  {"id":"i","label":"INSERT INTO via Spark\n-> Spark invalidates the cache\nautomatically","color":"teal"},
  {"id":"m","label":"File added / deleted by hand\n-> Spark doesn't notice:\nstale results","color":"red"},
  {"id":"r","label":"REFRESH TABLE db.t\n(= spark.catalog.refreshTable)\ninvalidates metadata + cache;\nrefilled lazily on next query","color":"blue"}],
 "edges":[
  {"from":"f","to":"t","label":"listed by"},
  {"from":"t","to":"c","label":"cached as"},
  {"from":"i","to":"t"},
  {"from":"m","to":"f"},
  {"from":"r","to":"c","dashed":True}],
 "note":"Class demo: count 1000 -> INSERT -> 1001 -> 200-row file added by hand -> still 1001 -> REFRESH TABLE -> 1201."}
D["48_spark_catalog"]={"title":"The Spark catalog: metadata, never data","direction":"TB",
 "nodes":[
  {"id":"api","label":"spark.catalog API\nlistTables, tableExists,\ncacheTable, refreshTable","color":"gray"},
  {"id":"an","label":"Catalyst analyzer\nresolves table & column names\n(bad name -> AnalysisException)","color":"gray"},
  {"id":"db","label":"Databases\nmanaged & external tables,\nviews, functions\n(persistent)","color":"purple"},
  {"id":"gt","label":"global_temp\nglobal temp views\nall sessions, app lifetime","color":"blue"},
  {"id":"tv","label":"Temp views\none SparkSession\nnever persisted","color":"teal"},
  {"id":"ms","label":"Metastore database\nHive metastore / AWS Glue\n(with enableHiveSupport)","color":"purple"},
  {"id":"fs","label":"Data files\nHDFS / S3 at the table LOCATION\n(NOT in the catalog)","color":"orange"}],
 "edges":[
  {"from":"api","to":"db"},{"from":"an","to":"db"},
  {"from":"db","to":"ms","label":"stored in"},
  {"from":"db","to":"fs","label":"LOCATION points to","dashed":True}],
 "groups":[{"id":"cat","label":"Spark catalog (spark_catalog)","members":["db","gt","tv"],"color":"purple"}],
 "note":"spark.sql.catalogImplementation = hive (persistent) or in-memory (lost when the application stops)."}
D["49_aggregation_types"]={"title":"Three kinds of aggregation","direction":"LR",
 "nodes":[
  {"id":"in","label":"Input: 8 rows\nGermany x4, France x4\n(country, week, invoicevalue)","color":"gray"},
  {"id":"s","label":"SIMPLE\nselect(sum('invoicevalue'))\n\n-> 1 row\n(grand total)","color":"blue"},
  {"id":"g","label":"GROUPING\ngroupBy('country').agg(sum(...))\n\n-> 2 rows\n(one per country)","color":"purple"},
  {"id":"w","label":"WINDOWING\nsum(...).over(Window.partitionBy('country')...)\n\n-> 8 rows\n(every row + new column)","color":"teal"}],
 "edges":[{"from":"in","to":"s"},{"from":"in","to":"g"},{"from":"in","to":"w"}]}
D["50_window_anatomy"]={"title":"Anatomy of a window: running total per country","direction":"TB",
 "nodes":[
  {"id":"p","label":"1. partitionBy('country')\nwhich rows belong together?\nGermany rows | France rows | ...","color":"purple"},
  {"id":"o","label":"2. orderBy('weeknum')\norder inside each partition\nweek 48, 49, 50, 51","color":"blue"},
  {"id":"f","label":"3. rowsBetween(unboundedPreceding, currentRow)\nwhich rows count for THIS row?\nfirst row ... current row","color":"teal"},
  {"id":"r","label":"sum('invoicevalue').over(window)\nGermany wk48: 3309.75\nwk49: 7831.14   wk50: 12896.93   wk51: 14562.84","color":"green"}],
 "edges":[{"from":"p","to":"o"},{"from":"o","to":"f"},{"from":"f","to":"r"}],
 "note":"No frame given + orderBy => default RANGE frame: tied order values get the SAME total. State the frame explicitly."}
D["51_rank_functions"]={"title":"rank vs dense_rank vs row_number (ties at 100 and 99)","direction":"LR",
 "nodes":[
  {"id":"s","label":"Scores (desc)\nAnkur 100\nSatish 100\nKapil 100\nKaushik 99\nRam 99\nRohit 98","color":"gray"},
  {"id":"r","label":"rank()\n1\n1\n1\n4\n4\n6\n(gaps after ties)","color":"blue"},
  {"id":"d","label":"dense_rank()\n1\n1\n1\n2\n2\n3\n(no gaps)","color":"purple"},
  {"id":"n","label":"row_number()\n1\n2\n3\n4\n5\n6\n(always unique)","color":"teal"}],
 "edges":[{"from":"s","to":"r"},{"from":"s","to":"d"},{"from":"s","to":"n"}],
 "note":"Top-N per group / latest row per key: row_number() + filter rn <= N."}
D["52_lead_lag"]={"title":"lag and lead: look at the previous or next row","direction":"LR",
 "nodes":[
  {"id":"a","label":"Germany wk48\n1600","color":"blue"},
  {"id":"b","label":"Germany wk49\n1800","color":"blue"},
  {"id":"c","label":"Germany wk50\n1800","color":"blue"},
  {"id":"d","label":"Germany wk51\n1600","color":"blue"}],
 "edges":[
  {"from":"a","to":"b","label":"lag: 1600"},
  {"from":"b","to":"c","label":"lag: 1800"},
  {"from":"c","to":"d","label":"lag: 1800"}],
 "note":"Window.partitionBy('country').orderBy('weeknum')\nlag('invoicevalue') for wk48 = null (no earlier row) unless a default is given: lag(col, 1, 0).\nlead() reads the next row instead; wk51 gets null.\ninvoice_diff = invoicevalue - previous_week: null, 200, 0, -200"}
D["53_pivot"]={"title":"Pivot: long to wide","direction":"LR",
 "nodes":[
  {"id":"l","label":"LONG (groupBy loglevel, month)\nloglevel | month    | count\nINFO     | January  | 29119\nINFO     | February | 28983\nERROR    | January  | 4054\n... 60 rows","color":"gray"},
  {"id":"op","label":"groupBy('loglevel')\n.pivot('month', month_list)\n.count()","color":"purple"},
  {"id":"w","label":"WIDE\nloglevel | January | February | ...\nINFO     | 29119   | 28983    | ...\nERROR    | 4054    | ...      | ...\n5 rows x 12 month columns","color":"teal"}],
 "edges":[{"from":"l","to":"op"},{"from":"op","to":"w"}],
 "note":"Passing month_list skips the extra job that finds distinct values and fixes the column order.\nA misspelled value (e.g. 'Jan') becomes an all-null column."}
D["54_distinct_count_stages"]={"title":"df.distinct().count() on a 1.1 GB file","direction":"LR",
 "nodes":[
  {"id":"s1","label":"Stage 1: 9 tasks\n(9 x 128 MB partitions)\nread + LOCAL distinct","color":"blue"},
  {"id":"s2","label":"Stage 2: 200 tasks\n(spark.sql.shuffle.partitions)\nglobal distinct + partial count","color":"purple"},
  {"id":"s3","label":"Stage 3: 1 task\nsum the 200 partial counts\n-> result to driver","color":"teal"}],
 "edges":[{"from":"s1","to":"s2","label":"shuffle by row hash"},{"from":"s2","to":"s3","label":"200 numbers"}],
 "note":"Spark 3 AQE may coalesce the 200 shuffle partitions into fewer tasks."}
for k,v in D.items(): json.dump(v,open(f"ir8/{k}.json","w"),indent=1)
print(len(D))
