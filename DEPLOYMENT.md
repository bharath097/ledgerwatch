# Running Ledgerwatch — local and AWS

Two parts: run the full stack on your own machine, then move the same stack to a single AWS EC2 instance so you have a live URL you can point recruiters at. Both paths use the same `docker-compose.yml` — nothing gets rewritten between local and cloud.

---

## Part 1 — Run it locally

### 1. Prerequisites

| Tool | Version | Why | Install |
|---|---|---|---|
| Docker Desktop | latest | runs Kafka/Hadoop/Hive/Impala/Airflow as containers | [docker.com/products/docker-desktop](https://www.docker.com/products/docker-desktop) |
| Java (Temurin/OpenJDK) | 11 | compiles the Scala job | `brew install temurin@11` (Mac) / [adoptium.net](https://adoptium.net) (Windows/Linux) |
| sbt | 1.9.x | Scala build tool | `brew install sbt` (Mac) / [scala-sbt.org/download](https://www.scala-sbt.org/download.html) |
| Python | 3.10+ | runs the transaction generator | usually preinstalled; otherwise [python.org](https://www.python.org/downloads/) |
| Git | any recent | clone the repo | [git-scm.com](https://git-scm.com) |

**Docker resource allocation matters here.** Kafka + Hadoop (namenode+datanode) + Hive + Impala + Airflow together want real headroom. In Docker Desktop → Settings → Resources, set:
- CPUs: 4+
- Memory: **at least 8 GB, 12 GB is more comfortable**
- Disk: 20 GB free

If containers keep restarting or you see `OOMKilled` in `docker compose logs`, this is almost always the cause — raise the memory limit first before debugging anything else.

Verify prerequisites:
```bash
docker --version          # Docker version 24.x or later
docker compose version    # v2.x
java -version              # should say 11.x
sbt --version               # sbt script version: 1.9.x
python3 --version          # 3.10+
```

### 2. Clone and inspect

```bash
git clone https://github.com/<you>/ledgerwatch.git
cd ledgerwatch
```

### 3. Build the Scala streaming job

```bash
cd streaming
sbt assembly
```

This downloads Spark/Kafka dependencies the first time (a few minutes) and produces `target/scala-2.12/ledgerwatch-streaming-assembly-0.1.0.jar`. If `sbt assembly` fails immediately with a Java version error, confirm `java -version` says 11 — Spark 3.5.x does not run on Java 17+ without extra flags.

```bash
cd ..
```

### 4. Bring up the infrastructure

```bash
docker compose up -d zookeeper kafka namenode datanode hive-metastore-db hive-metastore hive-server impala
```

Watch startup — Hadoop's namenode/datanode handshake and the Hive metastore both take 30–90 seconds on first boot:
```bash
docker compose logs -f namenode hive-metastore
```
Wait until `namenode` logs settle and stop erroring on connection refused from `datanode` — that's the handshake completing.

Sanity checks:
```bash
# HDFS web UI
open http://localhost:9870

# Kafka is accepting connections
docker exec -it $(docker compose ps -q kafka) kafka-topics.sh --bootstrap-server localhost:9092 --list
```

### 5. Create the Hive tables

```bash
docker exec -it $(docker compose ps -q hive-server) beeline -u jdbc:hive2://localhost:10000 -f /dev/stdin < hive/create_tables.hql
```
If your `hive-server` image doesn't mount the repo, copy the file in first:
```bash
docker cp hive/create_tables.hql $(docker compose ps -q hive-server):/tmp/create_tables.hql
docker exec -it $(docker compose ps -q hive-server) beeline -u jdbc:hive2://localhost:10000 -f /tmp/create_tables.hql
```

### 6. Start the streaming job

```bash
docker compose run --rm spark-submit
```
Leave this running in its own terminal tab — it's a long-running streaming query, not a one-shot job. You'll see Spark's structured streaming progress logs (batch id, input rate, processed rows) every 10 seconds once traffic starts.

### 7. Start producing synthetic transactions

In a new terminal:
```bash
cd generator
pip install -r requirements.txt
python3 producer.py --bootstrap-servers localhost:9092 --rate 20
```
`--rate 20` publishes ~20 events/sec. Watch the `spark-submit` terminal — you should see non-zero `numInputRows` in the next progress log within about 10 seconds.

### 8. Bring up Airflow and view the dashboard

```bash
docker compose up -d airflow
open http://localhost:8080     # default standalone-mode credentials print in `docker compose logs airflow`
```

For the project dashboard itself, no server is needed — it's a static file:
```bash
open docs/index.html
# or, to serve it properly instead of file://:
cd docs && python3 -m http.server 8000
open http://localhost:8000
```

### 9. Shut it all down

```bash
docker compose down          # stop and remove containers, keep volumes
docker compose down -v       # also wipe HDFS/Hive data, start clean next time
```

### Common local issues

| Symptom | Fix |
|---|---|
| `datanode` keeps restarting | Docker memory too low — raise to 8GB+ in Docker Desktop settings |
| `sbt assembly` hangs on first run | Normal — it's resolving/downloading Spark + Kafka connector jars, can take 5-10 min on a slow connection |
| Kafka producer can't connect | Check `KAFKA_CFG_ADVERTISED_LISTENERS` in `docker-compose.yml` matches how you're connecting (`localhost:9092` from host, `kafka:9092` from inside another container) |
| Hive tables not visible to Impala | Run `hive/impala_refresh.hql` (`INVALIDATE METADATA`) — Impala caches its own catalog separately from Hive's metastore |
| `spark-submit` container exits immediately | Check `docker compose logs spark-submit` — usually a missing Hive metastore connection; confirm `hive-metastore` is healthy first |

---

## Part 2 — Deploy to AWS

### The approach, and why

The whole point of this build was low cost. The cheapest way to get a genuinely live, running pipeline (not just the static dashboard) is **one EC2 instance running the exact same `docker-compose.yml`** — no EMR, no MSK, no managed Kafka/Hadoop services, all of which cost far more and add complexity this project doesn't need. Keep the static dashboard on GitHub Pages (free, always up) and use EC2 only when you want to demo the live pipeline — stop the instance the rest of the time.

**Cost reality, checked against current AWS pricing (us-east-1):**

| Instance | vCPU / RAM | On-demand cost | Good for |
|---|---|---|---|
| t3.large | 2 / 8 GB | ~$0.083/hr (~$61/mo if left running 24/7) | tight — Hadoop+Hive+Impala+Kafka+Airflow together will be cramped |
| **t3.xlarge** | 4 / 16 GB | ~$0.166/hr (~$121/mo if left running 24/7) | **recommended** — comfortable headroom, matches local Docker Desktop sizing above |

The key move: **you are not paying for this 24/7.** Stop the instance between demos. A t3.xlarge stopped costs $0 in compute — you only pay ~$0.08/GB-month for the attached EBS volume (roughly $2-4/month for a 30-50GB volume) while stopped. Realistic cost if you spin it up for interviews/demos a few hours a week: **a few dollars a month**, not $121.

### 1. Create the instance

**Console path** (no AWS CLI needed):
1. EC2 → Launch instance
2. Name: `ledgerwatch-demo`
3. AMI: **Ubuntu Server 24.04 LTS**
4. Instance type: **t3.xlarge**
5. Key pair: create new, download the `.pem` file, keep it somewhere safe — you cannot re-download it
6. Network settings → Edit security group, add these inbound rules:

| Type | Port | Source | Why |
|---|---|---|---|
| SSH | 22 | My IP (not 0.0.0.0/0) | admin access only from your IP |
| Custom TCP | 8080 | My IP | Airflow UI |
| Custom TCP | 9870 | My IP | HDFS namenode UI |
| Custom TCP | 8000 | My IP or Anywhere | dashboard, if you serve it from here instead of GitHub Pages |

Do **not** open Kafka (9092), the Hive metastore (9083), or Impala (21050) to the internet — those have no auth in this build and are meant to be reached only from inside the Docker network or via SSH tunnel.

7. Storage: 40 GB gp3 (default 8GB is not enough for Hadoop + Docker images)
8. Launch

### 2. Connect and install prerequisites

```bash
chmod 400 ledgerwatch-demo.pem
ssh -i ledgerwatch-demo.pem ubuntu@<your-instance-public-ip>
```

Install Docker:
```bash
sudo apt-get update
sudo apt-get install -y ca-certificates curl gnupg
sudo install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg | sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg
sudo chmod a+r /etc/apt/keyrings/docker.gpg
echo \
  "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu \
  $(. /etc/os-release && echo "$VERSION_CODENAME") stable" | \
  sudo tee /etc/apt/sources.list.d/docker.list > /dev/null
sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin

# let ubuntu user run docker without sudo
sudo usermod -aG docker $USER
newgrp docker

docker --version
docker compose version
```

Install Java + sbt (only needed if you're building the jar on the instance rather than uploading a prebuilt one):
```bash
sudo apt-get install -y openjdk-11-jdk
echo "deb https://repo.scala-sbt.org/scalasbt/debian all main" | sudo tee /etc/apt/sources.list.d/sbt.list
curl -sL "https://keyserver.ubuntu.com/pks/lookup?op=get&search=0x2EE0EA64E40A89B84B2DF73499E82A75642AC823" | sudo apt-key add
sudo apt-get update
sudo apt-get install -y sbt
```

Install git and Python:
```bash
sudo apt-get install -y git python3-pip python3-venv
```

### 3. Get the code onto the instance

```bash
git clone https://github.com/<you>/ledgerwatch.git
cd ledgerwatch
```

### 4. Adjust Kafka's advertised listener for a real host

Locally, `KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092` works because everything is on one machine talking to itself. On EC2, anything connecting from outside the Docker network (like your local laptop running the producer against this instance) needs the instance's actual address. Edit `docker-compose.yml`:

```yaml
  kafka:
    environment:
      - KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://<instance-private-ip>:9092
```

Use the EC2 **private IP** if the producer will run from another container or from Airflow on the same instance; if you specifically want to publish events from your laptop over the internet, that needs a public listener plus opening port 9092 in the security group — given the "no auth on Kafka" caveat above, the safer default is: run the producer **on the EC2 instance itself**, not from your laptop.

### 5. Build and bring up the stack

Same commands as local, run on the instance:
```bash
cd streaming && sbt assembly && cd ..

docker compose up -d zookeeper kafka namenode datanode hive-metastore-db hive-metastore hive-server impala

docker cp hive/create_tables.hql $(docker compose ps -q hive-server):/tmp/create_tables.hql
docker exec -it $(docker compose ps -q hive-server) beeline -u jdbc:hive2://localhost:10000 -f /tmp/create_tables.hql

docker compose run -d --rm spark-submit

python3 -m venv venv && source venv/bin/activate
pip install -r generator/requirements.txt
python3 generator/producer.py --bootstrap-servers localhost:9092 --rate 20 &

docker compose up -d airflow
```

### 6. Reach the UIs securely

Rather than opening every UI port to the internet, tunnel over SSH — this is the safer default and costs nothing extra:
```bash
ssh -i ledgerwatch-demo.pem -L 8080:localhost:8080 -L 9870:localhost:9870 ubuntu@<instance-public-ip>
```
Now `http://localhost:8080` (Airflow) and `http://localhost:9870` (HDFS) on **your own laptop** are tunneled to the instance — nothing is actually exposed publicly.

### 7. Keep it running unattended (optional)

If you want the stack to survive SSH disconnects and instance reboots, add a systemd unit rather than relying on a terminal session:
```bash
sudo tee /etc/systemd/system/ledgerwatch.service > /dev/null << 'EOF'
[Unit]
Description=Ledgerwatch docker compose stack
Requires=docker.service
After=docker.service

[Service]
WorkingDirectory=/home/ubuntu/ledgerwatch
ExecStart=/usr/bin/docker compose up
ExecStop=/usr/bin/docker compose down
Restart=always
User=ubuntu

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl enable ledgerwatch
sudo systemctl start ledgerwatch
```

### 8. Stop it when you're not demoing (this is the cost control)

```bash
# from your laptop, with AWS CLI configured, or via the console:
aws ec2 stop-instances --instance-ids <your-instance-id>

# start it again before an interview:
aws ec2 start-instances --instance-ids <your-instance-id>
```
Stopping (not terminating) preserves everything on disk — Docker images, Hive tables, the built jar. Starting it back up takes under a minute; `docker compose up -d` (or the systemd service, if you set that up) brings the stack back.

**Note:** the instance gets a new public IP each time you start it unless you attach an Elastic IP (free while attached to a running instance, ~$3.60/month if left unattached — so only allocate one if you want a stable address, and release it if you stop using the instance for a while).

### 9. Put the dashboard on a real AWS URL (optional — GitHub Pages already does this for free)

If you'd rather the dashboard live under an AWS domain instead of GitHub Pages:
```bash
aws s3 mb s3://ledgerwatch-dashboard-<your-unique-suffix>
aws s3 website s3://ledgerwatch-dashboard-<your-unique-suffix> --index-document index.html
aws s3 cp docs/index.html s3://ledgerwatch-dashboard-<your-unique-suffix>/index.html --acl public-read
```
This gives you a URL like `http://ledgerwatch-dashboard-<suffix>.s3-website-us-east-1.amazonaws.com` for a few cents a month in storage. Adding HTTPS and a custom domain on top needs CloudFront + ACM + Route 53 — worth doing only if you specifically want a branded URL; it's not necessary for a portfolio link.

### AWS cost summary

| Item | Cost |
|---|---|
| t3.xlarge, running only during demos (~10 hrs/month) | ~$1.70/month |
| t3.xlarge, left running 24/7 | ~$121/month — don't do this |
| EBS 40GB gp3, while instance is stopped | ~$3.20/month |
| Elastic IP, attached to a running instance | $0 |
| Elastic IP, while instance is stopped | ~$3.60/month — release it if not needed |
| S3 static dashboard hosting | pennies/month |
| GitHub Pages dashboard hosting | $0 |

**Practical recommendation:** keep the dashboard on GitHub Pages (it's free and always live), and only start the EC2 instance right before an interview or when sending a recruiter a "click here to see it live" link, then stop it afterward. That keeps this genuinely close to $0/month while still being a real, runnable, cloud-deployed pipeline you can point to.
