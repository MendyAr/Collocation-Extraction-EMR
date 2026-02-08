# Collocation Extraction EMR

## 📖 Overview
This project implements **Collocation Extraction** using MapReduce. It processes large text corpora using Amazon EMR (MapReduce) to discover statistically significant word collocations.

## 👥 Author
Mendy Aharonian


---

## Setup

```bash
# Build the project
mvn clean package -Ppipeline
# Upload jar file to S3
aws s3 cp target/collocation-extraction-emr-1.0.jar s3://bucket-name/jars/collocation-extraction-emr-1.0.jar
```

---

## ▶️ Running the Project
The entry point is `App.java`.

```bash
# Run the project
mvn clean compile exec:java -Dexec.mainClass="App" -Dexec.classpathScope=test
```

---

## 🔄 Map‑Reduce Workflow
1. **Mapper** – Reads each input line from S3, normalises text (lower‑casing, punctuation removal), tokenises into words, and generates all adjacent word pairs (bigrams). For each bigram it emits a key `word1_word2` with a value of `1`. This creates a massive intermediate key‑value set representing raw co‑occurrence counts.
2. **Combiner** – Runs on each mapper node to locally aggregate identical keys, emitting `(word1_word2, partialCount)`. This dramatically reduces the amount of data shuffled across the network.
3. **Reducer** – Receives all partial counts for a given bigram, sums them to obtain the total frequency `f(word1,word2)`. It also looks up individual word frequencies `f(word1)` and `f(word2)` (computed in a preceding job or via a side‑input) and calculates statistical association measures such as **Log‑Likelihood Ratio (LLR)**. The reducer emits a line `word1 word2 LLR-score`.
After the reduce phase, it writes the collocations to `result.txt` in the output S3 bucket.

The implementation strives for efficiency by:
- Using **combiner** to minimise shuffle size.
- Leveraging **EMR’s auto‑scaling** configuration.
- Streaming data directly from S3 without intermediate storage on the driver node.

---

## 📂 Output
The job writes a plain‑text file `result.txt` to the specified S3 output bucket. Each line represents a discovered collocation and its association strength, sorted by LLR descending.

```
word1 word2 LLR-score
```

- **word1 word2** – the two tokens forming the bigram (tokens are lower‑cased and punctuation‑free).
- **LLR-score** – the Log‑Likelihood Ratio statistic measuring how strongly the two words co‑occur compared to chance. Higher values indicate a more significant association.

You can download `result.txt` directly from the S3 console or using the AWS CLI (`aws s3 cp s3://bucket-name/output/result.txt .`). This file can be further processed for downstream analysis or visualisation.


---

## 📝 Notes & Additional Functionality
- **Scalability** – The EMR cluster is configured with dynamic instance provisioning based on workload.
- **Cost optimisation** – Spot instances are used where possible, and the job terminates the cluster automatically after completion.
- **Extra features** – The pipeline includes a stop‑word filter.

---
