# Streaming Data Engineer Bootcamp: Launch Live

Material for the **DataMaroc Bootcamps** live on **YouTube**, **Sunday 6 December 2026**.
Speakers: **Marouane Ghoulami** (Senior Data Engineer), **Mohammed Errakho** (Senior Data Engineer · Tech Lead).

| Folder | What's inside |
|---|---|
| [`slides/`](slides/) | The presentation (23 slides, speaker notes included) |
| [`lab/`](lab/) | The live demo: 5 Moroccan use cases, streamed and processed on your laptop with one `docker compose up` |
| [`catalogue/`](catalogue/) | The 4-page offer catalogue (PDF + page images) |
| [`cover/`](cover/) | Announcement visuals (16:9 and 4:5) |

Tonight we launch the new **Streaming Data Engineer** programme. No deep dive: what each module is for, why the job
market wants these skills, what streaming changes for real Moroccan companies (live demo), and how a streaming
project differs from the batch projects most of us have built.

## The plan (~1h30)

| Part | Time | What |
|---|---|---|
| Why streaming, now | ~10 min | From the nightly batch to the event: what changes, who needs it |
| The programme | ~15 min | 6 modules: the headline and the why of each one |
| The job market | ~15 min | Real job offers: Morocco first, then France, Europe, the world. Salaries |
| Live demo | ~25 min | 5 Moroccan companies, 5 domains: Kafka-like topics, Spark-like processing, Streamlit dashboards |
| Batch vs streaming, the offer | ~10 min | What a streaming project really changes, the catalogue, how to join |
| Q&A | rest | |

---

## Part 1 · Why streaming, now

```
 BATCH      events ──► files ──► (wait for the night) ──► job at 02:00 ──► report at 08:00     decision: tomorrow
 STREAMING  events ──► topic ──► processing, continuously ──► alert / dashboard in seconds    decision: now
```

A batch pipeline answers *"what happened yesterday?"*. A streaming pipeline answers *"what is happening right now,
and what do we do about it?"*. Banks scoring card payments, telecom operators watching their network, factories
listening to their machines, rail operators informing passengers, retailers refilling shelves: they all need the
second answer. That's why companies hire data engineers who can build and run streaming pipelines.

## Part 2 · The programme: 6 modules

| # | Module | In one line | Why you need it |
|---|---|---|---|
| 1 | **CI/CD with GitHub Actions** | test, build and deploy pipelines automatically | a streaming pipeline runs 24/7: you can't deploy it by hand or break it on a Friday night |
| 2 | **Streaming fundamentals & Spark Structured Streaming** | real time vs batch, micro-batches, windows, watermarks, state | the concepts every streaming system shares, on the engine most companies already run (Databricks) |
| 3 | **Apache Kafka & Confluent** | topics, partitions, producers, consumers, consumer groups, Schema Registry, Connect | Kafka is the backbone: it's the word you'll find in almost every streaming job offer |
| 4 | **Apache Beam, Dataflow & Pub/Sub** | one model for batch and stream, managed on Google Cloud | the serverless way to stream on GCP, without running clusters |
| 5 | **Data Governance & Security** | quality, lineage, catalog, access control, compliance | real-time data is often personal or financial data: it must be trusted and protected |
| 6 | **Capstone: end-to-end streaming project** | ingestion → real-time processing → storage → exposure | the project you show in an interview: proof that you can build the whole chain |

**What you leave with:** the vocabulary and the reflexes of a streaming data engineer, a public capstone project on
GitHub, pipelines deployed by CI/CD and infrastructure as code, and the exact stack that the job offers below ask for.

## Part 3 · The job market

We searched public job boards (Rekrute, Indeed, LinkedIn-type aggregators, company career pages) in **December 2026**.
Offers move fast: open each link to check it's still open. The point is not one offer, it's the pattern: **Kafka,
Spark Streaming, Flink, Pub/Sub, real time** appear again and again, in data engineer, developer and DevOps roles.

### Morocco

| Employer | Role, city | What they ask |
|---|---|---|
| Crédit du Maroc | [Data Engineer](https://freehire.me/jobs/lead-data-engineer-credit-du-maroc-vlhvtdmm), Grand Casablanca, CDI | Spark, Hive, **Kafka, Flink** |
| CGI Maroc | [Data Engineer Java/Scala](https://www.rekrute.com/offre-emploi-data-engineer-java-scala-senior-hf-recrutement-cgi-technologies-et-solutions-maroc-casablanca-188636.html), Casablanca | **streaming and batch** pipelines, Kafka, Spark, BigQuery, low latency |
| ALTEN Maroc | [Data Engineer Java/Scala, Data Platform](https://www.rekrute.com/offre-emploi-data-engineer-java-scala-experimente-data-platform-recrutement-alten-maroc-rabat-188980.html), Rabat | batch **and real-time** pipelines on GCP: Spark, Kafka, **Pub/Sub**, BigQuery, dbt |
| ALTEN Maroc | [DevOps Consultant Kafka](https://www.rekrute.com/en/offre-emploi-consultant-devops-senior-kafka-recrutement-alten-maroc-rabat-184762.html), Rabat | running Kafka on Kubernetes and GCP |
| DXC – CDG | [Kafka Developer](https://www.rekrute.com/en/offre-emploi-developpeur-senior-kafka-recrutement-dxc---cdg-casablanca-186112.html), Casablanca | Kafka development |
| Devoteam | [Data Engineer](https://www.naukrigulf.com/senior-data-engineer-jobs-in-morocco-in-devoteam-international-4-to-9-years-n-cd-10002691-jid-291225500665), Casablanca | real-time flows with **Kafka** (topics, partitions, schemas, offsets), NiFi |
| Theodo Maroc | [Data Engineering](https://jobs.lever.co/theodo/0b55719d-fade-4ae2-9556-bf25fb7dfb4e), Casablanca | Hadoop, Spark, **Kafka** |
| LINKWAY | [Big Data Modernization Engineer](https://freehire.me/jobs/big-data-modernization-engineer-casablanca-linkway-ukalxpm6), Casablanca | **Kafka** for ingestion and event streams, Spark, Airflow, Cloudera |

Many offers come from consulting firms (CGI, ALTEN, Devoteam, DXC, Theodo): they staff banks, telecoms and
international clients, often from Morocco for France. A 2026 salary guide puts a Moroccan data engineer
**starting out (0-2 years) at about 13,000-20,000 MAD gross per month** ([Jobsquare 2026](https://www.jobsquare.ma/blog/108/metiers-et-salaires-de-la-data-au-maroc-en-2026-analyst-scientist-engineer-ai/),
[Jobsquare career guide](https://www.jobsquare.ma/blog/data-engineer-maroc-salaire-carriere/)): indicative ranges,
to compare with real offers.

### France

| Employer | Role, city | What they ask, pay when published |
|---|---|---|
| Voodoo | [Data Engineer – Streaming Platform](https://jobs.lever.co/voodoo/093a6e28-542f-4752-8a2b-9fe32ac622f2), Paris | **Kafka, Flink or Spark Structured Streaming**, 2+ years of real-time pipelines |
| 3DS Outscale | [Ingénieur développement Kafka](https://www.3ds.com/fr/careers/jobs/ingenieur-developpement-kafka-f-h-550576), Vélizy, CDI | streaming and messaging architectures on Kubernetes |
| Finance client (via ESN) | [Data Engineering – Real-Time & Streaming](https://www.hellowork.com/fr-fr/emplois/85227074.html), Paris/Chartres, CDI | strong **Flink and Kafka** |
| Paris employer | [Data Engineer Kafka Java](https://candidat.francetravail.fr/offres/recherche/detail/0573613), Paris, CDI | **55,000-70,000 € gross/year** (offer published in 2025) |
| Adikteev | [Data Engineer](https://www.hellowork.com/fr-fr/emplois/80889098.html), Paris | hands-on Kafka, 36,000-50,000 €/year |

### Europe and the world

| Where | Example | Signal |
|---|---|---|
| Netherlands | [Adyen – Software Engineer, Streaming Platform](https://www.themuse.com/jobs/adyen/senior-software-engineer-streaming-platform), Amsterdam | Kafka + Flink platform team at a payments company |
| Germany (remote) | [Engineer – Real-Time Data Systems](https://jobs.lever.co/jobgether/a83762e6-bc2c-4e43-9b76-7dcf98efe976) | Kafka, Flink or Pulsar |
| Germany (remote) | [Data Engineer](https://apply.workable.com/leadfeeder/jobs/view/519F24FB2C.md) | **65,000-70,000 €**, streaming ingestion in the role |
| United States | [PayScale Apache Kafka skill average, via Kore1](https://www.kore1.com/kafka-engineer-salary-guide/) | average base **≈ $129k**, all job titles |
| Worldwide | [Kore1 Kafka engineer salary guide](https://www.kore1.com/kafka-engineer-salary-guide/) | Kafka appears in roughly **a quarter** of data engineering postings; streaming puts engineers "in a different salary tier" |

### Do streaming engineers earn more?

The signal is consistent: Kafka and Spark Streaming come up **again and again** in data offers, and salary guides
place streaming profiles above batch-only ones ([Kore1](https://www.kore1.com/kafka-engineer-salary-guide/)). Be honest
with the audience: there is **no rigorous study** that measures an exact "streaming premium" (the figures that
circulate, such as +$30-70k, come from job-board blogs). What the offers show is simpler: the roles that ask for Kafka
and Flink are the ones with more responsibility, and they are fewer people who can fill them.

---

## Part 4 · The live demo: 5 Moroccan companies, 5 domains

> **Illustrative scenarios with simulated data.** We picked five well-known Moroccan companies from five domains to
> show *why* streaming matters in each one. The events, numbers and incidents are generated by our code: they are
> **not** these companies' real data, systems or figures, and we don't claim that they use these exact solutions.

| Company | Domain | The stream | What the stream job does | Batch would... |
|---|---|---|---|---|
| 🏦 **Crédit du Maroc** | Banking | card payments | velocity and "small tests abroad then cash-out" rules per card → **block the card** in seconds | find the fraud the next morning, after the money is gone |
| 📶 **Orange Maroc** | Telecom | a KPI report per cell every 5 s | dropped-call rate per city, degraded cluster → **page the on-call engineer** | show the outage in the next day's report |
| 🏭 **OCP Group** | Industry · IoT | vibration, temperature, pressure per asset every 2 s | rolling average + trend per pump/conveyor → **predict the breakdown** and plan the intervention | see the drift after the breakdown |
| 🚄 **ONCF** | Rail | train position and delay every 5 s | delay crosses 10 min → **notify the passengers**; 3 late trains → declare a disruption | publish a punctuality report the next day |
| 🛒 **Marjane** | Retail | checkout lines + stock counts | stock = last count − sales since, sales velocity → **predict the stock-out** | load sales overnight, find the empty shelf too late |

### How the demo works (no Kafka, no Spark: a faithful simulation)

```
 producer ──────────► topics ──────────────────► processor ─────────────────► serving DB ──► dashboard :8501
 5 systems publish    3 partitions per topic,      micro-batch every 2 s:       SQLite          Streamlit, 1 page
 events, forever      append-only logs, offsets,   state per key, event-time                    per company,
 (+ incidents)        consumer group, lag          windows, watermark, alerts                   "Inject an incident"
 = Kafka producers    = Kafka                      = Spark Structured Streaming
```

Everything is small, readable Python (`lab/streamsim/`), so you can open it and see the ideas the real tools
implement: partitioning by key, offsets and commits, lag, micro-batches, stateful processing, tumbling windows,
watermarks and late events, at-least-once (offsets committed *after* the results are written).

### Run it: 100% free

You need **Docker Desktop** (or GitHub Codespaces). Then:

```bash
cd lab
docker compose up -d --build        # ~1 minute the first time
```

Open **http://localhost:8501**:

1. **Overview**: pick a topic and **follow the messages**: they arrive in the 3 partitions (offsets, commits, lag),
   then one message at a time goes through the stages of the stream job, each shown as the equivalent PySpark
   Structured Streaming code (`readStream` → `from_json` → `withWatermark` → state → rule → `window` →
   `writeStream`) with the real output of that stage for that message. Below: events per second, offsets and lag,
   the micro-batches.
2. One page per company: why streaming, live KPIs, charts, the alerts of the stream job, the board, batch vs streaming.
3. Click **⚡ Inject an incident** on a page: the producer starts the incident, the alert appears within seconds.
   Incidents also start automatically, one company every 70 s (`AUTO_INCIDENT_SECONDS` in `docker-compose.yml`).

```bash
docker compose logs -f processor    # watch the micro-batches: "batch 42: 107 records in 5 ms"
docker compose down -v              # stop and delete the data
```

Without Docker: `pip install -r lab/requirements.txt`, then from `lab/`, in three terminals:
`python -m streamsim.producer`, `python -m streamsim.processor`, `streamlit run dashboard/app.py`.

| Problem | Fix |
|---|---|
| `self-signed certificate in certificate chain` during the build | corporate proxy: put your company's root CA in `lab/certs/` (see its README) |
| port 8501 already used | change `"8501:8501"` to `"8502:8501"` in `docker-compose.yml` |
| "No data yet" on the dashboard | wait 10 s: the processor creates the database on its first micro-batch |

---

## Part 5 · Batch project vs streaming project

| | Batch project | Streaming project |
|---|---|---|
| Data arrives | as files or tables, once a day/hour | as events, continuously, forever |
| Latency | hours | seconds |
| The job | starts, processes, **ends** | **never ends**: it runs 24/7 |
| Typical stack | Airflow, dbt, BigQuery, Spark batch | Kafka, Spark Structured Streaming, Flink, Beam/Dataflow, Pub/Sub |
| Hard parts | backfills, idempotent re-runs, data quality | state, ordering, late events and watermarks, exactly-once, schema evolution, back-pressure |
| When it fails | re-run it tomorrow | consumer lag grows now: alerting and on-call |
| Testing | run on a sample, compare outputs | replay a topic, test the state, simulate late and duplicate events |
| What it proves in an interview | you can model and transform data | you can build and operate a live system |

The good news: you don't throw batch away. A streaming engineer still uses SQL, data modeling and orchestration; the
programme adds the real-time layer on top.

## Part 6 · The offer

The **Streaming Data Engineer** programme: **6 modules**, Kafka · Spark, access 1 month:
**500 DH** (students) · **800 DH** (employees). It is also included in the **Premium** offer (17 modules: Data
Engineering & AI + Streaming, 900 / 1,300 DH). The full catalogue is in [`catalogue/`](catalogue/).

Contact: [www.datamaroc-bootcamps.com](https://www.datamaroc-bootcamps.com) · contact@datamaroc-bootcamps.com ·
[LinkedIn](https://linkedin.com/company/datamarocbootcamps)

---

## Glossary

| Term | Meaning |
|---|---|
| Event | something that happened, with the time it happened (a payment, a sensor reading, a sale) |
| Topic / partition | a named stream of events / one of its ordered, append-only parts |
| Offset | the position of an event in its partition |
| Consumer group, commit, lag | readers sharing a topic / saving the position read / how far behind they are |
| Micro-batch | Spark Structured Streaming processes the new events every N seconds |
| State | what the job remembers between events (per card, per cell, per asset) |
| Window | a time bucket for aggregates (e.g. 10 s tumbling windows) |
| Event time / processing time | when it happened / when we process it |
| Watermark | how late an event may arrive and still count; older events are dropped |
| At-least-once / exactly-once | an event may be processed twice after a crash / exactly once |
| CI/CD | automatic tests, build and deployment |
| Pub/Sub, Dataflow, Beam | Google's managed messaging, its managed stream engine, and the programming model it runs |
