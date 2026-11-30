# Running the project on your own machine

A step-by-step guide for the assessor. Each step is a list of commands to paste into a terminal, run from the repository folder unless it says otherwise.

The guide is written for **macOS with Homebrew**, the machine the final results came from. On Linux, install the same versions with your package manager; the commands after installation are the same.

**Start with Steps 1–5 (MongoDB).** MongoDB needs no Hadoop and runs the full data in under two minutes. MapReduce and Pig (Steps 6–7) need only Java and Hadoop. Hive (Step 8) needs the most setup.

## What you need

| Software | Version tested | Needed for |
|---|---|---|
| Python | 3.10 or newer (tested 3.12) | Everything |
| PostgreSQL | 16 | Everything (stores results) |
| MongoDB Community | 8.0 | MongoDB pipeline |
| Java (OpenJDK) | 17 | MapReduce, Pig, Hive |
| Hadoop | 3.4 or 3.5 | MapReduce, Hive (Pig optional) |
| Pig | 0.18.0 (script installs it) | Pig pipeline |
| Hive | 4.x (tested 4.2.1) | Hive pipeline |

Disk: about 1 GB free, plus about 500 MB for Pig. RAM: 8 GB is enough for every pipeline.

---

## Step 1. Get the code and install Python packages

```bash
git clone https://github.com/Navya2208/NOSQL_PROJECT.git
cd NOSQL_PROJECT
python3 -m venv .venv
.venv/bin/pip install -e ".[dev]"
```

This installs the `etl` command into `.venv/bin/`.

## Step 2. Install the databases (macOS)

```bash
brew install postgresql@16
brew tap mongodb/brew
brew install mongodb-community@8.0
brew services start mongodb-community@8.0
```

Check that MongoDB is running: `brew services list` should show `mongodb-community@8.0` as **started**.

(Instead of Homebrew, `scripts/dev_mongodb.sh start` downloads MongoDB's official macOS build into `work/mongodb` and starts it on `localhost:27017`.)

## Step 3. Start PostgreSQL and create the tables

```bash
bash scripts/dev_postgres.sh start
.venv/bin/etl init-db
```

This starts a private PostgreSQL inside the project folder (`work/pgdata`), listening on `localhost:5433` with user `etl` and no password. It does not touch any other PostgreSQL on your machine.

If it says the port is in use, another copy is already running: `kill $(lsof -t -iTCP:5433 -sTCP:LISTEN)` and start again.

## Step 4. Download the NASA logs and run the tests

```bash
bash scripts/download_data.sh
.venv/bin/pytest
```

The script downloads the two official files (July and August 1995, about 35 MB compressed) into `data/` and unpacks them. They are never modified. All tests should pass.

## Step 5. Run the MongoDB pipeline

The easiest way is the menu: run `etl` on its own and choose the pipeline, batch size and input.

```bash
.venv/bin/etl
```

The same run without the menu:

```bash
.venv/bin/etl run --pipeline mongodb --batch-size 500000
.venv/bin/etl report --latest
```

The run ends with `succeeded: 3,461,613 records in 8 batches`. The report is read from PostgreSQL. See Step 9 for how to check the results.

---

## Settings for Steps 6–8 (every new terminal)

The Java engines need these settings. Run them in each new terminal, from the repository folder:

```bash
brew install openjdk@17 hadoop hive          # once
export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
export HADOOP_HOME="$(brew --prefix hadoop)/libexec"
export HADOOP_CONF_DIR="$HADOOP_HOME/etc/hadoop"
export HIVE_HOME="$(brew --prefix hive)/libexec"
export HDFS_BIN="$HADOOP_HOME/bin/hdfs"
export ETL_HIVE_URL="jdbc:hive2://127.0.0.1:10000/nasa_logs"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$HIVE_HOME/bin:$PATH"
source scripts/mapreduce_env.sh
```

`java -version` should now say 17. An older Java (for example, Anaconda's Java 8) makes Hadoop 3.5 fail with `UnsupportedClassVersionError`.

## Step 6. Run the MapReduce pipeline

MapReduce runs Hadoop in local mode on local files, so no HDFS is needed. The pipeline compiles its own Java jobs on the first run.

```bash
.venv/bin/etl run --pipeline mapreduce --batch-size 500000
```

## Step 7. Run the Pig pipeline

```bash
bash scripts/dev_pig.sh install      # once: downloads Pig 0.18.0 into work/pig and checks Apache's checksum
.venv/bin/etl run --pipeline pig --batch-size 500000
```

Pig runs in local mode.

## Step 8. Run the Hive pipeline

Hive needs HDFS and a running HiveServer2.

**8a. Configure single-node HDFS (once).** HDFS uses port 9820 here; port 9000 is often taken by another program on a Mac.

```bash
mkdir -p ~/hadoop-data/name ~/hadoop-data/data
cat > "$HADOOP_CONF_DIR/core-site.xml" <<'EOF'
<?xml version="1.0"?>
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://localhost:9820</value></property>
</configuration>
EOF
cat > "$HADOOP_CONF_DIR/hdfs-site.xml" <<EOF
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.namenode.name.dir</name><value>file://$HOME/hadoop-data/name</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file://$HOME/hadoop-data/data</value></property>
</configuration>
EOF
hdfs namenode -format -nonInteractive
```

**8b. Start HDFS (after every restart).**

```bash
hdfs --daemon start namenode
hdfs --daemon start datanode
hdfs dfs -mkdir -p /tmp && hdfs dfs -chmod 1777 /tmp
jps                                  # should list NameNode and DataNode
```

**8c. Create the Hive metastore (once).**

```bash
schematool -dbType derby -initSchema -url "jdbc:derby:$HOME/metastore_db;create=true"
```

**8d. Start HiveServer2 (after every restart), from the repository folder.**

```bash
export HADOOP_HEAPSIZE=4096 HADOOP_OPTS="-Xmx4g" HADOOP_CLIENT_OPTS="-Xmx4g"
nohup hiveserver2 \
  --hiveconf javax.jdo.option.ConnectionURL="jdbc:derby:$HOME/metastore_db;create=true" \
  --hiveconf hive.aux.jars.path="file://$HIVE_HOME/lib/commons-collections-3.2.2.jar,file://$PWD/pipelines/hive/build/latin1-serde.jar" \
  --hiveconf hive.execution.engine=mr \
  --hiveconf hive.server2.tez.initialize.default.sessions=false \
  --hiveconf hive.server2.tez.sessions.per.default.queue=0 \
  --hiveconf hive.query.results.cache.enabled=false \
  --hiveconf hive.server2.thrift.port=10000 \
  --hiveconf hive.server2.thrift.bind.host=127.0.0.1 \
  --hiveconf hive.server2.enable.doAs=false \
  > /tmp/hive.log 2>&1 &
```

Wait about a minute, then create the database (once) and test the connection:

```bash
beeline -u "jdbc:hive2://127.0.0.1:10000/default" -e "CREATE DATABASE IF NOT EXISTS nasa_logs"
beeline -u "$ETL_HIVE_URL" -e "SELECT 1"
```

**8e. Run it.**

```bash
.venv/bin/etl run --pipeline hive --batch-size 500000
```

Hive is the slowest pipeline: allow about 10 minutes.

---

## Step 9. Check the results

**List runs and see a report.**

```bash
.venv/bin/etl runs                          # every run, with its ID, pipeline and runtime
.venv/bin/etl report --latest               # whole-run results of the latest run
.venv/bin/etl report --latest --batch 3     # results for batch 3 only
```

**Compare two runs.** Pass two run IDs copied from `etl runs`. Every line should say identical.

```bash
.venv/bin/etl compare --runs RUN_ID_A RUN_ID_B
```

**Check against the independent reference.** The reference is a plain-Python version of the specification, used only for testing.

```bash
.venv/bin/python tests/run_reference.py --batch-size 500000
.venv/bin/etl runs                          # note the reference run's ID
.venv/bin/etl compare --runs REFERENCE_RUN_ID YOUR_RUN_ID
```

**Prove each batch was an unchanged slice of the raw files.**

```bash
.venv/bin/etl verify --run RUN_ID
```

**Look at the stored results directly in PostgreSQL.**

```bash
psql -h localhost -p 5433 -U etl -d etl
```

Then inside `psql`:

```sql
\dt
SELECT run_id, pipeline, batch_size, batch_count, record_count, malformed_count, runtime_seconds FROM runs ORDER BY started_at DESC;
SELECT * FROM q2_top_resources WHERE batch_id = 0 ORDER BY run_id, request_count DESC LIMIT 20;
\q
```

`batch_id = 0` rows are the whole-run results; `1`…`n` are per batch. (If `psql` is not found, use `"$(brew --prefix postgresql@16)/bin/psql"`.)

## Quick test on a small sample

To check a pipeline in seconds rather than minutes, run it on the 346-line golden sample:

```bash
.venv/bin/python tests/run_reference.py --input tests/golden/sample.log --batch-size 50
.venv/bin/etl run --pipeline mongodb --input tests/golden/sample.log --batch-size 50
.venv/bin/etl runs
.venv/bin/etl compare --runs REFERENCE_RUN_ID YOUR_RUN_ID
```

Replace `mongodb` with `mapreduce`, `pig` or `hive`.

## Expected results on the full data

Every pipeline, at batch size 500,000, should give:

- 3,461,613 records, 3,461,612 parsed, 1 malformed (July's cut-off last line);
- 8 batches, 4 per file;
- whole-run top page `/images/NASA-logosmall.gif`, with 208,723 requests and 81,510 distinct hosts.

Approximate runtimes on the test machine (MacBook, Apple M3, 8 GB RAM): MongoDB 1.5 min, MapReduce 2 min, Pig 3 min, Hive 10 min. Full timings are in `evidence/benchmark/` and the report.

## Benchmark (optional)

To repeat our timings, with every run checked against the reference and against MongoDB:

```bash
.venv/bin/python benchmark/run_benchmark.py --pipelines mongodb pig --batch-sizes 500000 --repeats 3
```

Results are written to `benchmark/results/`.

## Troubleshooting

| Problem | Fix |
|---|---|
| `connection refused` on port 5433 | `bash scripts/dev_postgres.sh start` |
| MongoDB connection error | `brew services start mongodb-community@8.0` |
| `UnsupportedClassVersionError` | Run the settings block before Step 6 again; `java -version` must say 17 |
| NameNode won't start, `BindException` | Another program has the port; check with `lsof -i :9820` |
| Hive: `not allowed to impersonate` | Start HiveServer2 with `hive.server2.enable.doAs=false` (Step 8d) |
| Hive: `return code 2 from MapRedTask` | Out of memory: set the 4 GB heap variables in Step 8d and restart HiveServer2 |
| Hive error details | `$TMPDIR/$USER/hive.log` on a Mac, `/tmp/$USER/hive.log` on Linux |

## Stopping everything

```bash
bash scripts/dev_postgres.sh stop
brew services stop mongodb-community@8.0
pkill -f HiveServer2
hdfs --daemon stop datanode
hdfs --daemon stop namenode
```

More detail: [README.md](README.md) (tool and commands), [SPEC.md](SPEC.md) (rules every pipeline follows), [benchmark/SETUP_MAC.md](benchmark/SETUP_MAC.md) (the benchmark machine's setup).
