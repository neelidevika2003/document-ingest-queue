# Document Ingest Queue

![Recover interrupted work without duplicate results. RESULT   1 completed document, 1 attempt](assets/preview.png)

A local worker queue for text ingestion. Submit a batch twice or restart a worker after it claims a document. Content hashes deduplicate submissions, and a lease lets another worker recover interrupted work.

## Reproduce the example

```bash
python ingest.py submit sample.txt sample.txt
python ingest.py drain
python ingest.py status
```

The included text produces one completed record, nine words, and two occurrences of “orders”. Use `--db PATH` before the subcommand to choose another queue.

## How recovery works

| Event | Persisted outcome |
| --- | --- |
| Submit identical bytes | The SHA-256 key resolves to the existing row |
| Two workers claim work | A short SQLite write transaction serializes claims |
| Worker stops before completion | After the lease expires another worker can claim the same row |
| Old worker returns after reassignment | Its ownership token can no longer update the record |
| Invalid UTF-8 | A terminal failure records the reason and lets processing continue |

[The worker](ingest.py) accepts UTF-8 text up to 1 MB per document. Extraction can run again after a crash. A guarded write selects the winning result. This sample targets a single host with a shared SQLite file.

## Run the tests

Use Python 3.12 from this directory.

```bash
python -m unittest discover -v
```
