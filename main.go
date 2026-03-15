package main

import (
	"bufio"
	"encoding/csv"
	"errors"
	"flag"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type bucketWriter struct {
	index int
	file  *os.File
	buf   *bufio.Writer
	ch    chan string
	err   atomic.Value // stores error
}

func newBucketWriters(count int, dir string) ([]*bucketWriter, []string, error) {
	writers := make([]*bucketWriter, count)
	paths := make([]string, count)
	for i := 0; i < count; i++ {
		path := filepath.Join(dir, fmt.Sprintf("bucket_%05d.tmp", i))
		f, err := os.Create(path)
		if err != nil {
			return nil, nil, fmt.Errorf("create bucket %d: %w", i, err)
		}
		bw := &bucketWriter{
			index: i,
			file:  f,
			buf:   bufio.NewWriterSize(f, 1<<20), // 1 MiB buffer
			ch:    make(chan string, 8192),
		}
		writers[i] = bw
		paths[i] = path
		go func(w *bucketWriter) {
			for s := range w.ch {
				if _, err := w.buf.WriteString(s); err != nil {
					w.err.Store(err)
					continue
				}
				if err := w.buf.WriteByte('\n'); err != nil {
					w.err.Store(err)
					continue
				}
			}
			if err := w.buf.Flush(); err != nil {
				w.err.Store(err)
			}
			_ = w.file.Close()
		}(bw)
	}
	return writers, paths, nil
}

func (bw *bucketWriter) close() error {
	close(bw.ch)
	if v := bw.err.Load(); v != nil {
		return v.(error)
	}
	return nil
}

func fnvIndex(s string, mod int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(s))
	return int(h.Sum32() % uint32(mod))
}

func autodetectCSV(cwd string) (string, error) {
	matches, err := filepath.Glob(filepath.Join(cwd, "*.csv"))
	if err != nil {
		return "", err
	}
	if len(matches) == 0 {
		return "", errors.New("no .csv file found in current directory")
	}
	// Prefer specific known file name if present
	for _, m := range matches {
		if strings.EqualFold(filepath.Base(m), "vicidial_recycle_campaign.csv") {
			return m, nil
		}
	}
	// Otherwise pick the largest file
	type cand struct {
		path string
		size int64
	}
	cs := make([]cand, 0, len(matches))
	for _, m := range matches {
		fi, err := os.Stat(m)
		if err == nil && fi.Mode().IsRegular() {
			cs = append(cs, cand{path: m, size: fi.Size()})
		}
	}
	if len(cs) == 0 {
		return matches[0], nil
	}
	sort.Slice(cs, func(i, j int) bool { return cs[i].size > cs[j].size })
	return cs[0].path, nil
}

func findPhoneColumn(r *csv.Reader) (int, []string, error) {
	header, err := r.Read()
	if err != nil {
		return -1, nil, fmt.Errorf("read header: %w", err)
	}
	phoneIdx := -1
	for i, h := range header {
		if strings.EqualFold(strings.TrimSpace(h), "phone_number") {
			phoneIdx = i
			break
		}
	}
	if phoneIdx == -1 {
		return -1, header, fmt.Errorf("phone_number column not found in header")
	}
	return phoneIdx, header, nil
}

func partitionPhones(inputPath string, buckets int, workers int, hasHeader bool, tmpDir string, logEvery uint64) ([]string, uint64, error) {
	inFile, err := os.Open(inputPath)
	if err != nil {
		return nil, 0, err
	}
	defer inFile.Close()

	if tmpDir == "" {
		tmpDir, err = os.MkdirTemp("", "phone_buckets_")
		if err != nil {
			return nil, 0, fmt.Errorf("mktemp: %w", err)
		}
	} else {
		if err := os.MkdirAll(tmpDir, 0o755); err != nil {
			return nil, 0, fmt.Errorf("mkdir %s: %w", tmpDir, err)
		}
	}

	writers, paths, err := newBucketWriters(buckets, tmpDir)
	if err != nil {
		return nil, 0, err
	}

	jobs := make(chan string, 65536)
	var wwg sync.WaitGroup
	wwg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wwg.Done()
			for phone := range jobs {
				idx := fnvIndex(phone, buckets)
				writers[idx].ch <- phone
			}
		}()
	}

	r := csv.NewReader(bufio.NewReaderSize(inFile, 4<<20)) // 4 MiB read buffer
	r.ReuseRecord = true
	r.FieldsPerRecord = -1    // tolerate variable field counts
	r.LazyQuotes = true       // tolerate unescaped quotes
	r.TrimLeadingSpace = true // trim spaces
	var phoneIdx int
	if hasHeader {
		idx, _, err := findPhoneColumn(r)
		if err != nil {
			return nil, 0, err
		}
		phoneIdx = idx
	} else {
		// Assume known column index if no header (fallback to common position 13 if not provided)
		phoneIdx = 13 // user-provided header shows phone_number position
	}

	var seen uint64
	var skipped uint64
	start := time.Now()
	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			atomic.AddUint64(&skipped, 1)
			continue
		}
		if phoneIdx >= len(rec) {
			continue
		}
		phone := strings.TrimSpace(rec[phoneIdx])
		if phone == "" {
			continue
		}
		jobs <- phone
		n := atomic.AddUint64(&seen, 1)
		if logEvery > 0 && n%logEvery == 0 {
			fmt.Printf("Partitioned %d rows in %s\n", n, time.Since(start).Truncate(time.Second))
		}
	}
	close(jobs)
	wwg.Wait()

	var cerr error
	for _, bw := range writers {
		if err := bw.close(); err != nil && cerr == nil {
			cerr = err
		}
	}
	if cerr != nil {
		return nil, seen, cerr
	}
	if skipped > 0 {
		fmt.Printf("Skipped %d malformed rows during partitioning\n", skipped)
	}
	return paths, seen, nil
}

func dedupeBucketsToOutput(bucketPaths []string, outputPath string) (uint64, error) {
	outFile, err := os.Create(outputPath)
	if err != nil {
		return 0, err
	}
	defer outFile.Close()
	writer := csv.NewWriter(bufio.NewWriterSize(outFile, 4<<20))
	// Header
	if err := writer.Write([]string{"phone_number"}); err != nil {
		return 0, err
	}

	var uniqueCount uint64
	for i, p := range bucketPaths {
		f, err := os.Open(p)
		if err != nil {
			return uniqueCount, fmt.Errorf("open bucket %d: %w", i, err)
		}
		scanner := bufio.NewScanner(bufio.NewReaderSize(f, 4<<20))
		// Increase scanner buffer just in case
		buf := make([]byte, 0, 1024)
		scanner.Buffer(buf, 1024*1024)
		seen := make(map[string]struct{})
		for scanner.Scan() {
			s := strings.TrimSpace(scanner.Text())
			if s == "" {
				continue
			}
			if _, ok := seen[s]; ok {
				continue
			}
			seen[s] = struct{}{}
			if err := writer.Write([]string{s}); err != nil {
				_ = f.Close()
				return uniqueCount, err
			}
			uniqueCount++
		}
		if err := scanner.Err(); err != nil {
			_ = f.Close()
			return uniqueCount, err
		}
		_ = f.Close()
		// Remove bucket file to free disk space
		_ = os.Remove(p)
		// Flush periodically to keep memory bounded
		writer.Flush()
		if err := writer.Error(); err != nil {
			return uniqueCount, err
		}
		fmt.Printf("Dedupe completed for bucket %d/%d, unique so far: %d\n", i+1, len(bucketPaths), uniqueCount)
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		return uniqueCount, err
	}
	return uniqueCount, nil
}

// partitionPhonesMulti reads multiple CSV files and partitions phone numbers into shared buckets.
func partitionPhonesMulti(inputPaths []string, buckets int, workers int, hasHeader bool, tmpDir string, logEvery uint64) ([]string, uint64, error) {
	if len(inputPaths) == 0 {
		return nil, 0, fmt.Errorf("no input files provided for merge mode")
	}
	var err error
	if tmpDir == "" {
		tmpDir, err = os.MkdirTemp("", "phone_buckets_")
		if err != nil {
			return nil, 0, fmt.Errorf("mktemp: %w", err)
		}
	} else {
		if err := os.MkdirAll(tmpDir, 0o755); err != nil {
			return nil, 0, fmt.Errorf("mkdir %s: %w", tmpDir, err)
		}
	}

	writers, paths, err := newBucketWriters(buckets, tmpDir)
	if err != nil {
		return nil, 0, err
	}

	jobs := make(chan string, 65536)
	var wwg sync.WaitGroup
	wwg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wwg.Done()
			for phone := range jobs {
				idx := fnvIndex(phone, buckets)
				writers[idx].ch <- phone
			}
		}()
	}

	var seen uint64
	var skipped uint64
	var skippedLong uint64
	start := time.Now()
	for _, inputPath := range inputPaths {
		f, err := os.Open(inputPath)
		if err != nil {
			// skip unreadable file but continue others
			fmt.Fprintf(os.Stderr, "warn: cannot open %s: %v\n", inputPath, err)
			continue
		}
		r := csv.NewReader(bufio.NewReaderSize(f, 4<<20))
		r.ReuseRecord = true
		r.FieldsPerRecord = -1
		r.LazyQuotes = true
		r.TrimLeadingSpace = true

		var phoneIdx int
		if hasHeader {
			idx, _, err := findPhoneColumn(r)
			if err != nil {
				// If header missing in this file, try fallback to first column
				phoneIdx = 0
			} else {
				phoneIdx = idx
			}
		} else {
			phoneIdx = 0 // expect one-column CSVs
		}

		for {
			rec, err := r.Read()
			if err == io.EOF {
				break
			}
			if err != nil {
				atomic.AddUint64(&skipped, 1)
				continue
			}
			if phoneIdx >= len(rec) {
				continue
			}
			phone := strings.TrimSpace(rec[phoneIdx])
			if phone == "" {
				continue
			}
			// Filter: skip numbers with more than 10 digits (ignore non-digits)
			digits := 0
			for i := 0; i < len(phone); i++ {
				b := phone[i]
				if b >= '0' && b <= '9' {
					digits++
					if digits > 10 {
						break
					}
				}
			}
			if digits > 10 {
				atomic.AddUint64(&skippedLong, 1)
				continue
			}
			jobs <- phone
			n := atomic.AddUint64(&seen, 1)
			if logEvery > 0 && n%logEvery == 0 {
				fmt.Printf("Merged %d rows in %s\n", n, time.Since(start).Truncate(time.Second))
			}
		}
		_ = f.Close()
	}

	close(jobs)
	wwg.Wait()

	var cerr error
	for _, bw := range writers {
		if err := bw.close(); err != nil && cerr == nil {
			cerr = err
		}
	}
	if cerr != nil {
		return nil, seen, cerr
	}
	if skipped > 0 {
		fmt.Printf("Skipped %d malformed rows during merge\n", skipped)
	}
	if skippedLong > 0 {
		fmt.Printf("Skipped %d rows with >10 digits during merge\n", skippedLong)
	}
	return paths, seen, nil
}

func main() {
	var (
		inPath     string
		outPath    string
		workers    int
		buckets    int
		tmpDir     string
		hasHeader  bool
		logEvery   uint64
		modeCreate bool
		modeMerge  bool
	)
	flag.StringVar(&inPath, "in", "", "input CSV path (auto-detect if empty)")
	flag.StringVar(&outPath, "out", "unique_phone_numbers.csv", "output CSV path")
	flag.IntVar(&workers, "workers", 0, "number of workers (default: 90% of CPUs)")
	flag.IntVar(&buckets, "buckets", 0, "number of hash buckets (default: max(256, workers*4))")
	flag.StringVar(&tmpDir, "tmpdir", "", "temporary directory for bucket files (default: system temp)")
	flag.BoolVar(&hasHeader, "header", true, "input has header row")
	flag.Uint64Var(&logEvery, "log-every", 1_000_000, "log progress every N rows (0 disables)")
	flag.BoolVar(&modeCreate, "create", false, "create unique phones from a single CSV (default mode)")
	flag.BoolVar(&modeMerge, "merge", false, "merge multiple CSVs of phone_number into a unique set")
	flag.Parse()

	// Mode selection
	if !modeCreate && !modeMerge {
		modeCreate = true
	}
	if modeCreate && modeMerge {
		fmt.Fprintln(os.Stderr, "please specify only one of -create or -merge")
		os.Exit(1)
	}

	// Inputs handling
	var mergeInputs []string
	if modeCreate {
		// Positional argument support: first non-flag arg is input CSV
		if inPath == "" {
			args := flag.Args()
			if len(args) > 0 {
				inPath = args[0]
			}
		}
	} else {
		// Merge: all remaining args are input CSVs
		mergeInputs = flag.Args()
		if len(mergeInputs) == 0 && inPath != "" {
			mergeInputs = []string{inPath}
		}
		if len(mergeInputs) == 0 {
			fmt.Fprintln(os.Stderr, "merge mode requires one or more input CSV paths as arguments")
			os.Exit(1)
		}
	}

	if inPath == "" {
		cwd, _ := os.Getwd()
		p, err := autodetectCSV(cwd)
		if err != nil {
			fmt.Fprintln(os.Stderr, "auto-detect input CSV:", err)
			os.Exit(1)
		}
		inPath = p
	}

	if workers <= 0 {
		ncpu := runtime.NumCPU()
		w := int(float64(ncpu) * 0.90)
		if w < 1 {
			w = 1
		}
		workers = w
	}
	if buckets <= 0 {
		b := workers * 4
		if b < 256 {
			b = 256
		}
		buckets = b
	}

	if modeCreate {
		fmt.Printf("Mode: create\nInput: %s\nOutput: %s\nWorkers: %d (%.0f%% of %d CPUs)\nBuckets: %d\n", inPath, outPath, workers, 100*float64(workers)/float64(runtime.NumCPU()), runtime.NumCPU(), buckets)
	} else {
		fmt.Printf("Mode: merge\nInputs: %d files\nOutput: %s\nWorkers: %d (%.0f%% of %d CPUs)\nBuckets: %d\n", len(mergeInputs), outPath, workers, 100*float64(workers)/float64(runtime.NumCPU()), runtime.NumCPU(), buckets)
	}

	// Benchmark: total elapsed time
	totalStart := time.Now()

	// Phase 1: Partition
	var paths []string
	var rows uint64
	if modeCreate {
		var err error
		if inPath == "" {
			cwd, _ := os.Getwd()
			p, derr := autodetectCSV(cwd)
			if derr != nil {
				fmt.Fprintln(os.Stderr, "auto-detect input CSV:", derr)
				os.Exit(1)
			}
			inPath = p
		}
		paths, rows, err = partitionPhones(inPath, buckets, workers, hasHeader, tmpDir, logEvery)
		if err != nil {
			fmt.Fprintln(os.Stderr, "partition error:", err)
			os.Exit(1)
		}
	} else {
		var err error
		paths, rows, err = partitionPhonesMulti(mergeInputs, buckets, workers, hasHeader, tmpDir, logEvery)
		if err != nil {
			fmt.Fprintln(os.Stderr, "merge partition error:", err)
			os.Exit(1)
		}
	}
	fmt.Printf("Partitioned %d rows into %d buckets\n", rows, len(paths))

	// Phase 2: Dedupe and output
	start := time.Now()
	uniq, err := dedupeBucketsToOutput(paths, outPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "dedupe error:", err)
		os.Exit(1)
	}
	fmt.Printf("Wrote %d unique phone numbers to %s in %s\n", uniq, outPath, time.Since(start).Truncate(time.Second))
	fmt.Printf("Total elapsed: %s\n", time.Since(totalStart).Truncate(time.Second))
}
