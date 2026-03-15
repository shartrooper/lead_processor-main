## Lead Processor

A fast, memory-safe Go tool to extract unique phone numbers from massive CSVs and to merge multiple processed CSVs. It streams data with a worker pool (~90% of CPU cores), partitions to hash buckets on disk to keep RAM low, deduplicates, and writes a single column CSV `phone_number`.

### Build

```powershell
go build -v .
```

This produces `lead_processor.exe` on Windows (or `lead_processor` on other OSes).

### Modes

- `-create` (default): Process a single CSV containing many columns, ignore all except `phone_number`, dedupe, write `unique_phone_numbers.csv` by default.
- `-merge`: Merge one or more CSVs that contain only `phone_number` (or with a `phone_number` header). Dedupe across files and write one output.

### Usage

Create mode examples:

```powershell
./lead_processor.exe .\vicidial_recycle_campaign.csv
./lead_processor.exe -create -in .\input.csv -out .\unique.csv
```

Merge mode examples:

```powershell
./lead_processor.exe -merge .\unique1.csv .\unique2.csv -out .\combined_unique.csv
```

### Flags

- `-create`: Create unique phones from a single CSV (default mode if neither mode is specified)
- `-merge`: Merge multiple CSVs into a unique set
- `-in`: Input CSV path (single file). If omitted in `-create`, auto-detects the largest `.csv` in the cwd or `vicidial_recycle_campaign.csv`
- `-out`: Output CSV path (default `unique_phone_numbers.csv`)
- `-workers`: Worker count (default ~90% of CPU cores)
- `-buckets`: Hash bucket count (default `max(256, workers*4)`)
- `-tmpdir`: Temp directory for bucket files (default system temp)
- `-header`: Input has a header row (default `true`). In `-merge`, set to `false` for headerless one-column CSVs
- `-log-every`: Progress interval (default `1,000,000`)

### Behavior & Considerations

- Fault tolerant CSV parsing: allows variable field counts, lazy quotes, and trims spaces; malformed rows are skipped and counted.
- Memory usage is bounded by streaming and on-disk partition buckets; only per-bucket dedupe maps are held briefly during output.
- Deduplication happens by hashing to buckets (stable FNV-1a), then unique-ing per bucket.
- Output header is always `phone_number`.
- In merge mode, numbers with more than 10 digits (counting only digits) are skipped and reported.
- Temporary bucket files are written to `-tmpdir` or the system temp; they are deleted after use.

### Performance

- Uses ~90% of CPU cores by default. Increase `-buckets` if you have super fast disks and want more parallel write targets.
- Progress logs show partition/merge counts and a final total elapsed time.

### Example end-to-end

```powershell
# Create unique phone list from a large multi-column CSV
./lead_processor.exe -create -in .\vicidial_recycle_campaign.csv -out .\unique_phone_numbers.csv

# Merge multiple already-processed unique lists, deduping across them
./lead_processor.exe -merge .\unique_a.csv .\unique_b.csv -out .\merged_unique.csv
```


