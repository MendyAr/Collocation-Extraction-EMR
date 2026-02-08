# Collocation Extraction using MapReduce

## 1. Project Overview
The objective is to automatically extract collocations from the **Google 2-grams dataset**.
- **Collocation**: A sequence of words that co-occur more frequently than expected by chance.
- **Metric**: Log Likelihood Ratio (LLR).
- **Deliverables**: Collocations **per decade** (e.g., 1990-1999, 2000-2009), sorted by LLR descending.
- **Languages**: English and Hebrew.

## 2. Technical Requirements

### Constraints
*   **No Memory Assumptions**: No assumptions about memory capacity.
*   **Efficiency**: Avoid generating redundant key-value pairs.
*   **Local Aggregation**: Use Combiners where possible.

### Data Sources (S3)
Files are in **Sequence File** format with block-level **LZO compression**.

| Language | Dataset | Path |
| :--- | :--- | :--- |
| **English** | 2-gram | `s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/2gram/data` |
| | 1-gram | `s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/1gram/data` |
| **Hebrew** | 2-gram | `s3://datasets.elasticmapreduce/ngrams/books/20090715/heb-all/2gram/data` |
| | 1-gram | `s3://datasets.elasticmapreduce/ngrams/books/20090715/heb-all/1gram/data` |

**Format**: Typically `ngram` `year` `match_count` `page_count` ...

## 3. Mathematical Model: Log Likelihood Ratio (LLR)
For two words $w_1$ and $w_2$:
*   $c_1$: Count of $w_1$
*   $c_2$: Count of $w_2$
*   $c_{12}$: Count of bigram $w_1 w_2$
*   $N$: Total words

**Formula**:
$$ \log \lambda = \log L(c_{12}, c_1, p) + \log L(c_2 - c_{12}, N - c_1, p) - \log L(c_{12}, c_1, p_1) - \log L(c_2 - c_{12}, N - c_1, p_2) $$

Where:
*   $L(k, n, x) = x^k (1-x)^{n-k}$
*   $p = c_2 / N$
*   $p_1 = c_{12} / c_1$
*   $p_2 = (c_2 - c_{12}) / (N - c_1)$

**LLR Value** = $-2 \log \lambda$ (or $2 * (\text{entropy difference})$).

## 4. Implementation Guidelines

### Pre-processing
*   **Stop Words**: Filter out any bigrams containing stop words. Use provided English/Hebrew stop word lists.
*   **Decades**: Results must be calculated per decade.

### Architecture
1.  **Step 1**: Count occurrences ($c_1, c_2, c_{12}, N$) per decade.
2.  **Step 2**: Aggregate and join counts.
    *   *Challenge*: Joining $c_1$ and $c_2$ with $c_{12}$ without memory overflow.
    *   *Solution*: **"Pairs" Pattern** (with Secondary Sort).
        *   **Pairs approach**: Emit event for each pair (e.g., `(w1, w2) -> 1`). Required because we do not assume memory fits all pairs for a word ("Stripes" approach).
        *   **Secondary Sort**: Ensure counts (`C(w2)`) arrive at the Reducer *before* the Bigram records `C(w1, w2)` so we can join them in a streaming fashion without buffering.
3.  **Step 3**: Calculate LLR and Sort.
    *   Top 100 per decade.

### Optimization
*   Use `Combiner` to reduce network traffic.
*   Use `SequenceFileInputFormat`.

## 5. Development Steps
1.  **Step1_WordCount**: Read Unigrams/Bigrams from Sequence Files. Parse "Word Year Count". Map to "Decade". Emit `(Key, Count)`.
2.  **Step2_Join**: Join counts. Requires smart key design for Secondary Sort (e.g., Key: `Decade, w1, type`).
3.  **Step3_LLR**: Calculate LLR.
4.  **Step4_Sort**: Sort outputs to get top 100 per decade.

