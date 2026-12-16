package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"os"
	"slices"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	_ "github.com/go-sql-driver/mysql"
)

const bucket = "readings"

// Marker prefixes in the bucket. Markers are empty objects whose key names a
// reading's object; they are not readings themselves.
const (
	inboxPrefix    = "inbox/"    // E: one marker per object not yet in the table; E_Batch: one per batch of keys
	arrivalsPrefix = "arrivals/" // F: arrivals/<UUIDv7>/<object key>, in arrival order
)

type reading struct {
	Device string    `json:"device"`
	Seq    int       `json:"seq"`
	Time   time.Time `json:"time"`
	Value  float64   `json:"value"`
}

// clientKey builds the object key from the reading itself, so a resent reading
// lands on the same key. The hour prefix lets the worker list only recent objects.
func clientKey(r reading) string {
	return fmt.Sprintf("%s/%s-%06d", r.Time.UTC().Format("2006/01/02/15"), r.Device, r.Seq)
}

// dbKey builds the object key from a MySQL auto-increment ID.
func dbKey(id int64) string {
	return fmt.Sprintf("db/%d", id)
}

// pattern is one of the ingest designs this experiment compares, chosen with PATTERN.
type pattern string

const (
	// patternA inserts an 'init' row, PUTs the object, then updates the row to
	// 'ready', all before the response. The key comes from the row's
	// auto-increment ID.
	patternA pattern = "A"
	// patternB writes in the same order as A, but the key comes from the
	// reading, so a resent reading finds its row again.
	patternB pattern = "B"
	// patternC PUTs the object, then inserts the row as 'ready', both before
	// the response. The worker adds rows for objects whose INSERT never ran.
	patternC pattern = "C"
	// patternD only PUTs the object before the response, so the response does
	// not need the database. The worker adds every row.
	patternD pattern = "D"
	// patternE PUTs the object and an inbox marker before the response. The
	// worker adds rows for the markers in batches and deletes them, so it only
	// reads what is not yet in the table.
	patternE pattern = "E"
	// patternF PUTs the object and an arrival marker named by a UUIDv7 before
	// the response. The worker reads the markers after the position it saved
	// last time, so it only reads what arrived since then.
	patternF pattern = "F"
	// patternG is F, except that when an arrival marker took longer than
	// lateMarkerAfter to put, the gateway inserts the row itself before it
	// answers, so a marker the worker may miss already has its row.
	patternG pattern = "G"
	// patternEBatch is E, except that the gateway gathers the keys of
	// markerBatchWindow into one marker, so a reading costs a fraction of a
	// marker PUT, GET and delete instead of a whole one.
	patternEBatch pattern = "E_Batch"
)

type config struct {
	pattern        pattern       // PATTERN
	crashRate      float64       // CRASH_AFTER_PUT_RATE
	slowMarkerRate float64       // SLOW_MARKER_RATE
	devices        int           // DEVICES
	readings       int           // READINGS per device
	gateway        string        // GATEWAY_URL
	clientTimeout  time.Duration // CLIENT_TIMEOUT in seconds
}

// loadConfig reads the config from environment variables and exits on an
// unknown PATTERN.
func loadConfig() config {
	cfg := config{
		pattern:        pattern(env("PATTERN", string(patternA))),
		crashRate:      env("CRASH_AFTER_PUT_RATE", 0.0),
		slowMarkerRate: env("SLOW_MARKER_RATE", 0.0),
		devices:        env("DEVICES", 3),
		readings:       env("READINGS", 200),
		gateway:        env("GATEWAY_URL", "http://gateway:8080"),
		clientTimeout:  time.Duration(env("CLIENT_TIMEOUT", 5)) * time.Second,
	}
	if !slices.Contains([]pattern{patternA, patternB, patternC, patternD, patternE, patternF, patternG, patternEBatch}, cfg.pattern) {
		log.Fatalf("unknown PATTERN %q", cfg.pattern)
	}
	return cfg
}

type command string

const (
	cmdGateway command = "gateway"
	cmdWorker  command = "worker"
	cmdClient  command = "client"
	cmdReport  command = "report"
)

// main runs the command named by the first argument.
func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: ingest gateway|worker|client|report")
	}
	cfg := loadConfig()
	switch cmd := command(os.Args[1]); cmd {
	case cmdGateway:
		runGateway(cfg, openDB(), openStore())
	case cmdWorker:
		runWorker(cfg, openDB(), openStore())
	case cmdClient:
		runClient(cfg)
	case cmdReport:
		runReport(cfg, openDB(), openStore())
	default:
		log.Fatalf("unknown command %q", cmd)
	}
}

// openDB opens the MySQL database.
func openDB() *sql.DB {
	db, err := sql.Open("mysql", "root:root@tcp(mysql:3306)/ingest?parseTime=true")
	if err != nil {
		log.Fatal(err)
	}
	return db
}

// openStore connects to the object storage and waits until the bucket exists,
// creating it if needed.
func openStore() *s3.Client {
	store := s3.New(s3.Options{
		BaseEndpoint: aws.String(env("S3_ENDPOINT", "http://s3:9000")),
		Region:       env("S3_REGION", "us-east-1"),
		Credentials:  credentials.NewStaticCredentialsProvider("admin", "password", ""),
		UsePathStyle: true,
		// S3-compatible stores do not all accept the checksums the SDK adds by default.
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	})
	ctx := context.Background()
	for range 30 {
		_, err := store.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(bucket)})
		if err != nil {
			_, err = store.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
		}
		if err == nil {
			return store
		}
		log.Print("waiting for object storage: ", err)
		time.Sleep(time.Second)
	}
	log.Fatal("object storage is not ready")
	return nil
}

// listObjects calls fn for every object in the bucket whose key starts with
// prefix.
func listObjects(ctx context.Context, store *s3.Client, prefix string, fn func(types.Object) error) error {
	return listPages(ctx, store, prefix, "", func(objs []types.Object) error {
		for _, obj := range objs {
			if err := fn(obj); err != nil {
				return err
			}
		}
		return nil
	})
}

// listPages calls fn with each page (up to 1000 objects) of the keys that start
// with prefix and sort after startAfter.
func listPages(ctx context.Context, store *s3.Client, prefix, startAfter string, fn func([]types.Object) error) error {
	input := &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(prefix)}
	if startAfter != "" {
		input.StartAfter = aws.String(startAfter)
	}
	pages := s3.NewListObjectsV2Paginator(store, input)
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return err
		}
		if len(page.Contents) == 0 {
			continue
		}
		if err := fn(page.Contents); err != nil {
			return err
		}
	}
	return nil
}

// env returns the environment variable key parsed as T, or fallback when it is
// unset or empty. It exits when the value does not parse.
func env[T string | int | float64](key string, fallback T) T {
	s := os.Getenv(key)
	if s == "" {
		return fallback
	}
	var v T
	var err error
	switch p := any(&v).(type) {
	case *string:
		*p = s
	case *int:
		*p, err = strconv.Atoi(s)
	case *float64:
		*p, err = strconv.ParseFloat(s, 64)
	}
	if err != nil {
		log.Fatalf("%s: %v", key, err)
	}
	return v
}
