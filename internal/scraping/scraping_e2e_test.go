package scraping

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"mobility-data-scraper/internal/compactor"
	"mobility-data-scraper/internal/types"

	"github.com/parquet-go/parquet-go"
	common "github.com/phd-kerger/gbfs-go-adapter/common"
	free_bike_status_2_3 "github.com/phd-kerger/gbfs-go-adapter/models/v2.3/free_bike_status"
	vehicle_status_3_0 "github.com/phd-kerger/gbfs-go-adapter/models/v3.0/vehicle_status"
)

func TestLiveGBFSEndToEnd(t *testing.T) {
	targets := []struct {
		name         string
		baseURL      string
		feedName     common.FeedName
		feedNames    []common.FeedName
		version      Version
		parquetFile  string
		idColumn     string
		validateRows func(*testing.T, *os.File, []byte, int64)
	}{
		{
			name:     "Dott_Stuttgart",
			baseURL:  "https://gbfs.api.ridedott.com/public/v2/stuttgart/gbfs.json",
			feedName: common.FeedName("free_bike_status"),
			feedNames: []common.FeedName{
				common.FeedName("free_bike_status"),
				common.FeedName("system_pricing_plans"),
				common.FeedName("station_information"),
				common.FeedName("vehicle_types"),
				common.FeedName("geofencing_zones"),
			},
			version:     SupportedVersions["2.3"],
			parquetFile: "free_bike_status.parquet",
			idColumn:    "bike_id",
			validateRows: func(t *testing.T, file *os.File, data []byte, timestamp int64) {
				t.Helper()
				var status free_bike_status_2_3.FreeBikeStatus
				if err := json.Unmarshal(data, &status); err != nil {
					t.Fatalf("decode saved v2 feed for comparison: %v", err)
				}
				want := types.FlattenFreeBikeStatus(&status, timestamp).Data
				sort.Slice(want, func(i, j int) bool {
					if want[i].BikeID == want[j].BikeID {
						return want[i].Timestamp < want[j].Timestamp
					}
					return want[i].BikeID < want[j].BikeID
				})
				got := readParquetRows[types.FlatBike](t, file)
				if !reflect.DeepEqual(got, want) {
					t.Errorf("Parquet rows differ from flattened v2 feed: got %d rows, want %d", len(got), len(want))
					for i := 0; i < len(got) && i < len(want); i++ {
						if !reflect.DeepEqual(got[i], want[i]) {
							t.Errorf("first row mismatch at index %d:\n got: %#v\nwant: %#v", i, got[i], want[i])
							break
						}
					}
				}
			},
		},
		{
			name:     "Bolt_Stuttgart",
			baseURL:  "https://api.mobidata-bw.de/sharing/gbfs/v3/bolt_stuttgart/gbfs",
			feedName: common.FeedName("vehicle_status"),
			feedNames: []common.FeedName{
				common.FeedName("vehicle_status"),
				common.FeedName("system_pricing_plans"),
				common.FeedName("station_information"),
				common.FeedName("vehicle_types"),
				common.FeedName("geofencing_zones"),
			},
			version:     SupportedVersions["3.0"],
			parquetFile: "vehicle_status.parquet",
			idColumn:    "vehicle_id",
			validateRows: func(t *testing.T, file *os.File, data []byte, timestamp int64) {
				t.Helper()
				var status vehicle_status_3_0.VehicleStatus
				if err := json.Unmarshal(data, &status); err != nil {
					t.Fatalf("decode saved v3 feed for comparison: %v", err)
				}
				flattenedStatus, err := types.FlattenVehicleStatus(&status, timestamp)
				if err != nil {
					t.Fatalf("flatten scraped v3 feed: %v", err)
				}
				want := flattenedStatus.Data
				sort.Slice(want, func(i, j int) bool {
					if want[i].VehicleID == want[j].VehicleID {
						return want[i].Timestamp < want[j].Timestamp
					}
					return want[i].VehicleID < want[j].VehicleID
				})
				got := readParquetRows[types.FlatVehicle](t, file)
				if !reflect.DeepEqual(got, want) {
					t.Errorf("Parquet rows differ from flattened v3 feed: got %d rows, want %d", len(got), len(want))
					for i := 0; i < len(got) && i < len(want); i++ {
						if !reflect.DeepEqual(got[i], want[i]) {
							t.Errorf("first row mismatch at index %d:\n got: %#v\nwant: %#v", i, got[i], want[i])
							break
						}
					}
				}
			},
		},
	}

	for _, target := range targets {
		t.Run(target.name, func(t *testing.T) {
			feeds, version, err := fetchFeedsFromGBFS(target.baseURL, nil, target.name)
			if err != nil {
				t.Fatalf("fetch GBFS root: %v", err)
			}
			if *version != target.version {
				t.Fatalf("GBFS version = %v, want %v", *version, target.version)
			}

			root := t.TempDir()
			inputRoot := filepath.Join(root, "json")
			outputRoot := filepath.Join(root, "parquet")
			day := time.Now().AddDate(0, 0, -1).Format("2006-01-02")
			expectedArchives := make(map[common.FeedName][]byte)
			var statusJSON []byte
			var statusTimestamp int64

			for _, feedName := range target.feedNames {
				var feedURL common.URL
				for _, feed := range *feeds {
					if feed.Name == feedName {
						feedURL = feed.URL
						break
					}
				}
				if feedURL == "" {
					t.Fatalf("feed %q not found in GBFS root", feedName)
				}

				feedInputDir := filepath.Join(inputRoot, target.name, string(feedName))
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				ctx = context.WithValue(ctx, ctxKey("target_name"), target.name)
				ctx = context.WithValue(ctx, ctxKey("feed_name"), feedName)
				ctx = context.WithValue(ctx, ctxKey("library_version"), *version)
				ctx = context.WithValue(ctx, ctxKey("dir_path"), feedInputDir)
				ctx = context.WithValue(ctx, ctxKey("feed_url"), feedURL)
				scrapeToFile(&ctx)
				cancel()

				files, err := filepath.Glob(filepath.Join(feedInputDir, "*", "*.json"))
				if err != nil {
					t.Fatalf("find scraped %q JSON: %v", feedName, err)
				}
				if len(files) != 1 {
					t.Fatalf("scrape of %q produced %d JSON files, want 1", feedName, len(files))
				}
				data, err := os.ReadFile(files[0])
				if err != nil {
					t.Fatalf("read scraped %q JSON: %v", feedName, err)
				}
				if err := validateSavedFeed(data); err != nil {
					t.Fatalf("scraped %q feed is invalid: %v", feedName, err)
				}

				filename := filepath.Base(files[0])
				timestamp, err := strconv.ParseInt(filename[:len(filename)-len(filepath.Ext(filename))], 10, 64)
				if err != nil {
					t.Fatalf("parse scraped %q timestamp from %q: %v", feedName, filename, err)
				}

				previousDayDir := filepath.Join(feedInputDir, day)
				if err := os.MkdirAll(previousDayDir, 0755); err != nil {
					t.Fatalf("create prior-day directory for %q: %v", feedName, err)
				}
				if err := os.Rename(files[0], filepath.Join(previousDayDir, filename)); err != nil {
					t.Fatalf("move scraped %q JSON into prior-day directory: %v", feedName, err)
				}

				if feedName == target.feedName {
					statusJSON = data
					statusTimestamp = timestamp
				} else {
					expectedArchives[feedName] = data
				}
			}

			targetInputDir := filepath.Join(inputRoot, target.name)
			targetOutputDir := filepath.Join(outputRoot, target.name)
			if err := compactor.Compact(targetInputDir, targetOutputDir); err != nil {
				t.Fatalf("compact scraped feed: %v", err)
			}

			parquetPath := filepath.Join(targetOutputDir, string(target.feedName), day, target.parquetFile)
			file, err := os.Open(parquetPath)
			if err != nil {
				t.Fatalf("open compacted Parquet file %q: %v", parquetPath, err)
			}
			defer file.Close()

			info, err := file.Stat()
			if err != nil {
				t.Fatalf("stat compacted Parquet file: %v", err)
			}
			parquetFile, err := parquet.OpenFile(file, info.Size())
			if err != nil {
				t.Fatalf("read compacted Parquet file: %v", err)
			}
			if gotRows := parquetFile.NumRows(); gotRows == 0 {
				t.Fatal("compacted Parquet file contains no rows")
			}
			if _, ok := parquetFile.Schema().Lookup(target.idColumn); !ok {
				t.Errorf("Parquet schema is missing %q column", target.idColumn)
			}
			target.validateRows(t, file, statusJSON, statusTimestamp)

			for feedName, want := range expectedArchives {
				archivePath := filepath.Join(targetOutputDir, string(feedName), day+".tar.gz")
				if err := assertArchiveContains(archivePath, want); err != nil {
					t.Errorf("validate %q archive: %v", feedName, err)
				}
			}
		})
	}
}

func validateSavedFeed(data []byte) error {
	var envelope struct {
		LastUpdated json.RawMessage `json:"last_updated"`
		Data        json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(data, &envelope); err != nil {
		return err
	}
	if len(envelope.LastUpdated) == 0 || bytes.Equal(bytes.TrimSpace(envelope.LastUpdated), []byte("null")) {
		return errors.New("missing last_updated")
	}
	if len(envelope.Data) == 0 || bytes.Equal(bytes.TrimSpace(envelope.Data), []byte("null")) {
		return errors.New("missing data")
	}
	if !json.Valid(envelope.Data) || strings.TrimSpace(string(envelope.Data)) == "" {
		return errors.New("invalid data")
	}
	return nil
}

func assertArchiveContains(path string, want []byte) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()

	gzipReader, err := gzip.NewReader(file)
	if err != nil {
		return err
	}
	defer gzipReader.Close()

	tarReader := tar.NewReader(gzipReader)
	for {
		_, err := tarReader.Next()
		if errors.Is(err, io.EOF) {
			return errors.New("archive does not contain a JSON member")
		}
		if err != nil {
			return err
		}
		got, err := io.ReadAll(tarReader)
		if err != nil {
			return err
		}
		if bytes.Equal(got, want) {
			return nil
		}
	}
}

func readParquetRows[T any](t *testing.T, file *os.File) []T {
	t.Helper()
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("rewind Parquet file before reading rows: %v", err)
	}

	reader := parquet.NewGenericReader[T](file)
	defer reader.Close()

	rows := make([]T, 256)
	var allRows []T
	for {
		n, err := reader.Read(rows)
		allRows = append(allRows, rows[:n]...)
		if errors.Is(err, io.EOF) {
			return allRows
		}
		if err != nil {
			t.Fatalf("read Parquet rows: %v", err)
		}
	}
}
