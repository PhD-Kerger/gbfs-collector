package compactor

import (
	"archive/tar"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress/zstd"
	gbfs_types "github.com/phd-kerger/gbfs-go-adapter/common"
	free_bike_status "github.com/phd-kerger/gbfs-go-adapter/models/v2.3/free_bike_status"
	"github.com/phd-kerger/gbfs-go-adapter/models/v3.0/vehicle_status"

	"mobility-data-scraper/internal/logging"
	"mobility-data-scraper/internal/types"
)

type JsonFile struct {
	Path      string
	Timestamp uint32
}

func collectJsonFiles(dir string) []JsonFile {
	re := regexp.MustCompile(`(\d+)\.json$`)
	var files []JsonFile
	_ = filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return nil
		}
		if !info.IsDir() && re.MatchString(path) {
			matches := re.FindStringSubmatch(path)
			if len(matches) > 1 {
				var ts uint32
				fmt.Sscanf(matches[1], "%d", &ts)
				files = append(files, JsonFile{Path: path, Timestamp: ts})
			}
		}
		return nil
	})
	return files
}

func Compact(inputDir, outputDir string) error {
	// get dirs in inputDir
	dirs := []string{}
	entries, err := os.ReadDir(inputDir)
	if err != nil {
		return fmt.Errorf("error reading input directory: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			dirs = append(dirs, filepath.Join(inputDir, entry.Name()))
		}
	}
	targetName := filepath.Base(inputDir)
	logging.Logger.Info("["+targetName+"] Compacting: found directories in input directory", "count", len(dirs))

	for _, feedInputDir := range dirs {
		if !gbfs_types.IsValidFeedName(filepath.Base(feedInputDir)) {
			logging.Logger.Warn("["+targetName+"] Compacting: invalid feed name in directory. Skipping", "directory", feedInputDir)
			continue
		}
		feedName := gbfs_types.FeedName(filepath.Base(feedInputDir))
		feedOutputDir := filepath.Join(outputDir, filepath.Base(feedInputDir))

		switch feedName {
		case gbfs_types.Feed_FreeBikeStatus:
			// check if there are folders in the input directory that are not in the format yyyy-mm-dd
			// if so append them to the feedInputDir and output dir
			dirsInInputDir, err := os.ReadDir(feedInputDir)
			if err != nil {
				logging.Logger.Error("["+targetName+"] Compacting: failed to read input target directory", "inputTargetDirPath", feedInputDir, "err", err)
				return fmt.Errorf("error reading input directory: %w", err)
			}
			oneOtherDirFound := false
			for _, dir := range dirsInInputDir {
				if dir.IsDir() && !regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`).MatchString(dir.Name()) {
					compactFreeBikeStatusToParquet(filepath.Join(feedInputDir, dir.Name()), filepath.Join(feedOutputDir, dir.Name()), targetName)
					oneOtherDirFound = true
				}
			}
			if !oneOtherDirFound {
				compactFreeBikeStatusToParquet(feedInputDir, feedOutputDir, targetName)
			}

		case gbfs_types.Feed_VehicleStatus:
			// check if there are folders in the input directory that are not in the format yyyy-mm-dd
			// if so append them to the feedInputDir and output dir
			dirsInInputDir, err := os.ReadDir(feedInputDir)
			if err != nil {
				logging.Logger.Error("["+targetName+"] Compacting: failed to read input target directory", "inputTargetDirPath", feedInputDir, "err", err)
				return fmt.Errorf("error reading input directory: %w", err)
			}
			oneOtherDirFound := false
			for _, dir := range dirsInInputDir {
				if dir.IsDir() && !regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`).MatchString(dir.Name()) {
					compactVehicleStatusToParquet(filepath.Join(feedInputDir, dir.Name()), filepath.Join(feedOutputDir, dir.Name()), targetName)
					oneOtherDirFound = true
				}
			}
			if !oneOtherDirFound {
				compactVehicleStatusToParquet(feedInputDir, feedOutputDir, targetName)
			}
		default:
			dirsInInputDir, err := os.ReadDir(feedInputDir)
			if err != nil {
				logging.Logger.Error("["+targetName+"] Compacting: failed to read input target directory", "inputTargetDirPath", feedInputDir, "err", err)
				return fmt.Errorf("error reading input directory: %w", err)
			}
			oneOtherDirFound := false
			for _, dir := range dirsInInputDir {
				if dir.IsDir() && !regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`).MatchString(dir.Name()) {
					oneOtherDirFound = true
					compactToTarGz(filepath.Join(feedInputDir, dir.Name()), filepath.Join(feedOutputDir, dir.Name()), feedName, targetName)
				}
			}
			if !oneOtherDirFound {
				compactToTarGz(feedInputDir, feedOutputDir, feedName, targetName)
			}
		}
	}
	return nil
}

func compactVehicleStatusToParquet(feedInputDir, feedOutputDir, targetName string) {
	logging.Logger.Info("["+targetName+"] Compacting vehicle_status to parquet", "output_dir", feedOutputDir, "input_dir", feedInputDir)

	var input_output_folders []struct {
		input  string
		output string
	}

	// Read the entries in the input target directory
	day_input_folders, err := os.ReadDir(feedInputDir)
	if err != nil {
		logging.Logger.Error("["+targetName+"] Compacting: failed to read input target directory", "inputTargetDirPath", feedInputDir, "err", err)
		return
	}

	for _, day_input_folder := range day_input_folders {
		if day_input_folder.IsDir() {
			// check if the date of the folder (yyy-mm-dd) is before today
			if day_input_folder.Name() >= time.Now().Format("2006-01-02") {
				logging.Logger.Info("["+targetName+"] Compacting: skipping folder (not before today)", "folder", day_input_folder.Name())
				continue
			}
			if day_input_folder.IsDir() {
				input_output_folders = append(input_output_folders, struct {
					input  string
					output string
				}{
					input:  filepath.Join(feedInputDir, day_input_folder.Name()),
					output: filepath.Join(feedOutputDir, day_input_folder.Name()),
				})
			}

		}
	}

	logging.Logger.Info("["+targetName+"] Compacting vehicle_status: found day folders", "count", len(input_output_folders))

	sem := make(chan struct{}, 8) // threadpool with 2 workers
	errCh := make(chan error, len(input_output_folders))

	for _, ioPair := range input_output_folders {
		sem <- struct{}{}
		go func(ioPair struct{ input, output string }) {
			defer func() { <-sem }()
			if err := compactOneDayOfVehicleStatusToParquet(ioPair.input, ioPair.output, targetName); err != nil {
				errCh <- fmt.Errorf("["+targetName+"] compacting vehicle_status failed for folder %s: %w", ioPair.input, err)
			} else {
				errCh <- nil
			}
		}(ioPair)
	}

	// Wait for all goroutines to finish
	for i := 0; i < len(input_output_folders); i++ {
		if err := <-errCh; err != nil {
			logging.Logger.Error("["+targetName+"] Compacting vehicle_status: error during folder conversion", "err", err)
		}
	}

}

func compactOneDayOfVehicleStatusToParquet(feedInputDir, feedOutputDir, targetName string) error {

	files := collectJsonFiles(feedInputDir)
	if len(files) == 0 {
		return fmt.Errorf("[Compactor] no JSON files found in %s", feedInputDir)
	}

	logging.Logger.Info("["+targetName+"] Compacting vehicle_status: processing day folder", "count", len(files), "input_dir", feedInputDir)

	// Create output directory if it doesn't exist
	if err := os.MkdirAll(feedOutputDir, 0755); err != nil {
		return fmt.Errorf("[Compactor] error creating output directory: %w", err)
	}
	// Create a Parquet file
	parquetFile, err := os.Create(filepath.Join(feedOutputDir, "vehicle_status.parquet"))
	if err != nil {
		return fmt.Errorf("[Compactor] error creating Parquet file: %w", err)
	}
	defer parquetFile.Close()

	parquetWriter := parquet.NewGenericWriter[types.FlatVehicle](parquetFile,
		parquet.Compression(&zstd.Codec{}), parquet.MaxRowsPerRowGroup(2147483647),
	)

	batchSize := 120

	var flatVehicleStatuses []types.FlatVehicle

	for i, file := range files {
		if i%100 == 0 && i > 0 {
			logging.Logger.Info("["+targetName+"] Compacting vehicle_status: progress", "processed", i, "total", len(files))
		}

		// Read JSON file
		jsonData, err := os.ReadFile(file.Path)
		if err != nil {
			logging.Logger.Error("["+targetName+"] Compacting vehicle_status: error reading JSON file", "file", file.Path, "err", err)
			continue
		}

		re := regexp.MustCompile(`"last_reported":([0-9]+\.[0-9]+E[0-9]+)`)
		converted := re.ReplaceAllStringFunc(string(jsonData), func(match string) string {
			reNum := regexp.MustCompile(`[0-9]+\.[0-9]+E[0-9]+`)
			numStr := reNum.FindString(match)
			if f, err := strconv.ParseInt(numStr, 10, 64); err == nil {
				return fmt.Sprintf(`"last_reported":%d`, f)
			}
			return match
		})

		// Unmarshal JSON into VehicleStatus
		var vehicleStatus vehicle_status.VehicleStatus
		if err := json.Unmarshal([]byte(converted), &vehicleStatus); err != nil {
			logging.Logger.Error("["+targetName+"] Compacting vehicle_status: error unmarshalling JSON file", "file", file.Path, "err", err)
			continue
		}

		// Flatten the VehicleStatus
		flatVehicleStatus, err := types.FlattenVehicleStatus(&vehicleStatus, int64(file.Timestamp))
		if err != nil {
			logging.Logger.Error("["+targetName+"] Compacting vehicle_status: error flattening JSON file", "file", file.Path, "err", err)
			continue
		}
		flatVehicleStatuses = append(flatVehicleStatuses, flatVehicleStatus.Data...)

		// Write batch when it reaches the size limit
		if len(flatVehicleStatuses) >= batchSize {
			sort.Slice(flatVehicleStatuses, func(i, j int) bool {
				if flatVehicleStatuses[i].VehicleID == flatVehicleStatuses[j].VehicleID {
					return flatVehicleStatuses[i].Timestamp < flatVehicleStatuses[j].Timestamp
				}
				return flatVehicleStatuses[i].VehicleID < flatVehicleStatuses[j].VehicleID
			})
			if len(flatVehicleStatuses) > 0 {
				// Write batch to Parquet
				if _, err := parquetWriter.Write(flatVehicleStatuses); err != nil {
					return fmt.Errorf("[Compactor] error writing batch to Parquet file: %w", err)
				}
			}
			flatVehicleStatuses = flatVehicleStatuses[:0] // Reset the slice for the next batch
		}
	}

	// Write remaining data
	if len(flatVehicleStatuses) > 0 {
		sort.Slice(flatVehicleStatuses, func(i, j int) bool {
			if flatVehicleStatuses[i].VehicleID == flatVehicleStatuses[j].VehicleID {
				return flatVehicleStatuses[i].Timestamp < flatVehicleStatuses[j].Timestamp
			}
			return flatVehicleStatuses[i].VehicleID < flatVehicleStatuses[j].VehicleID
		})

		if _, err := parquetWriter.Write(flatVehicleStatuses); err != nil {
			return fmt.Errorf("[Compactor] error writing final batch to Parquet file: %w", err)
		}
	}

	if err := parquetWriter.Close(); err != nil {
		logging.Logger.Error("["+targetName+"] Compacting vehicle_status: error closing Parquet writer", "err", err)
	}
	var vehicleParquetSizeBytes int64
	if info, err := os.Stat(filepath.Join(feedOutputDir, "vehicle_status.parquet")); err == nil {
		vehicleParquetSizeBytes = info.Size()
	}
	// Delete input directory after successful processing
	if err := os.RemoveAll(feedInputDir); err != nil {
		logging.Logger.Error("["+targetName+"] Compacting vehicle_status: error deleting input directory", "dir", feedInputDir, "err", err)
	} else {
		logging.Logger.Info("["+targetName+"] Compacting vehicle_status: deleted input directory", "dir", feedInputDir)
	}
	logging.Logger.Info("["+targetName+"] Compacting vehicle_status: completed", "files", len(files), "size_bytes", vehicleParquetSizeBytes)
	return nil
}

func compactFreeBikeStatusToParquet(feedInputDir, feedOutputDir, targetName string) {
	logging.Logger.Info("["+targetName+"] Compacting free_bike_status to parquet", "output_dir", feedOutputDir, "input_dir", feedInputDir)

	var input_output_folders []struct {
		input  string
		output string
	}

	// Read the entries in the input target directory
	day_input_folders, err := os.ReadDir(feedInputDir)
	if err != nil {
		logging.Logger.Error("["+targetName+"] Compacting: failed to read input target directory", "inputTargetDirPath", feedInputDir, "err", err)
		return
	}

	for _, day_input_folder := range day_input_folders {
		if day_input_folder.IsDir() {
			// check if the date of the folder (yyy-mm-dd) is before today
			if day_input_folder.Name() >= time.Now().Format("2006-01-02") {
				logging.Logger.Info("["+targetName+"] Compacting: skipping folder (not before today)", "folder", day_input_folder.Name())
				continue
			}
			if day_input_folder.IsDir() {
				input_output_folders = append(input_output_folders, struct {
					input  string
					output string
				}{
					input:  filepath.Join(feedInputDir, day_input_folder.Name()),
					output: filepath.Join(feedOutputDir, day_input_folder.Name()),
				})
			}

		}
	}

	logging.Logger.Info("["+targetName+"] Compacting free_bike_status: found day folders", "count", len(input_output_folders))

	sem := make(chan struct{}, 8) // threadpool with 2 workers
	errCh := make(chan error, len(input_output_folders))

	for _, ioPair := range input_output_folders {
		sem <- struct{}{}
		go func(ioPair struct{ input, output string }) {
			defer func() { <-sem }()
			if err := compactOneDayOfFreeBikeStatusToParquet(ioPair.input, ioPair.output, targetName); err != nil {
				errCh <- fmt.Errorf("["+targetName+"] compacting free_bike_status failed for folder %s: %w", ioPair.input, err)
			} else {
				errCh <- nil
			}
		}(ioPair)
	}

	// Wait for all goroutines to finish
	for i := 0; i < len(input_output_folders); i++ {
		if err := <-errCh; err != nil {
			logging.Logger.Error("["+targetName+"] Compacting free_bike_status: error during folder conversion", "err", err)
		}
	}

}

func compactOneDayOfFreeBikeStatusToParquet(feedInputDir, feedOutputDir, targetName string) error {

	files := collectJsonFiles(feedInputDir)
	if len(files) == 0 {
		return fmt.Errorf("[Compactor] no JSON files found in %s", feedInputDir)
	}

	logging.Logger.Info("["+targetName+"] Compacting free_bike_status: processing day folder", "count", len(files), "input_dir", feedInputDir)

	// Create output directory if it doesn't exist
	if err := os.MkdirAll(feedOutputDir, 0755); err != nil {
		return fmt.Errorf("[Compactor] error creating output directory: %w", err)
	}
	// Create a Parquet file
	parquetFile, err := os.Create(filepath.Join(feedOutputDir, "free_bike_status.parquet"))
	if err != nil {
		return fmt.Errorf("[Compactor] error creating Parquet file: %w", err)
	}
	defer parquetFile.Close()

	parquetWriter := parquet.NewGenericWriter[types.FlatBike](parquetFile,
		parquet.Compression(&zstd.Codec{}), parquet.MaxRowsPerRowGroup(2147483647),
	)

	batchSize := 120

	var flatBikeStatuses []types.FlatBike

	for i, file := range files {
		if i%100 == 0 && i > 0 {
			logging.Logger.Info("["+targetName+"] Compacting free_bike_status: progress", "processed", i, "total", len(files))
		}

		// Read JSON file
		jsonData, err := os.ReadFile(file.Path)
		if err != nil {
			logging.Logger.Error("["+targetName+"] Compacting free_bike_status: error reading JSON file", "file", file.Path, "err", err)
			continue
		}

		re := regexp.MustCompile(`"last_reported":([0-9]+\.[0-9]+E[0-9]+)`)
		converted := re.ReplaceAllStringFunc(string(jsonData), func(match string) string {
			reNum := regexp.MustCompile(`[0-9]+\.[0-9]+E[0-9]+`)
			numStr := reNum.FindString(match)
			if f, err := strconv.ParseFloat(numStr, 64); err == nil {
				return fmt.Sprintf(`"last_reported":%.0f`, f)
			}
			logging.Logger.Error("["+targetName+"] Compacting free_bike_status: error converting last_reported", "file", file.Path, "err", err)
			return match
		})

		// Unmarshal JSON into FlatFreeBikeStatus
		var freeBikeStatus free_bike_status.FreeBikeStatus
		if err := json.Unmarshal([]byte(converted), &freeBikeStatus); err != nil {
			logging.Logger.Error("["+targetName+"] Compacting free_bike_status: error unmarshalling JSON file", "file", file.Path, "err", err)
			continue
		}

		// Flatten the FreeBikeStatus
		flatBikeStatus := types.FlattenFreeBikeStatus(&freeBikeStatus, int64(file.Timestamp))
		flatBikeStatuses = append(flatBikeStatuses, flatBikeStatus.Data...)

		// Write batch when it reaches the size limit
		if len(flatBikeStatuses) >= batchSize {
			// sort the flatBikeStatuses slice by Timestamp and by BikeID
			sort.Slice(flatBikeStatuses, func(i, j int) bool {
				if flatBikeStatuses[i].BikeID == flatBikeStatuses[j].BikeID {
					return flatBikeStatuses[i].Timestamp < flatBikeStatuses[j].Timestamp
				}
				return flatBikeStatuses[i].BikeID < flatBikeStatuses[j].BikeID
			})
			if len(flatBikeStatuses) > 0 {
				// Write batch to Parquet
				if _, err := parquetWriter.Write(flatBikeStatuses); err != nil {
					return fmt.Errorf("[Compactor] error writing batch to Parquet file: %w", err)
				}
			}
			flatBikeStatuses = flatBikeStatuses[:0] // Reset the slice for the next batch
		}
	}

	// Write remaining data
	if len(flatBikeStatuses) > 0 {
		sort.Slice(flatBikeStatuses, func(i, j int) bool {
			if flatBikeStatuses[i].BikeID == flatBikeStatuses[j].BikeID {
				return flatBikeStatuses[i].Timestamp < flatBikeStatuses[j].Timestamp
			}
			return flatBikeStatuses[i].BikeID < flatBikeStatuses[j].BikeID
		})

		if _, err := parquetWriter.Write(flatBikeStatuses); err != nil {
			return fmt.Errorf("[Compactor] error writing final batch to Parquet file: %w", err)
		}
	}

	if err := parquetWriter.Close(); err != nil {
		logging.Logger.Error("["+targetName+"] Compacting free_bike_status: error closing Parquet writer", "err", err)
	}
	var bikeParquetSizeBytes int64
	if info, err := os.Stat(filepath.Join(feedOutputDir, "free_bike_status.parquet")); err == nil {
		bikeParquetSizeBytes = info.Size()
	}
	// Delete input directory after successful processing
	if err := os.RemoveAll(feedInputDir); err != nil {
		logging.Logger.Error("["+targetName+"] Compacting free_bike_status: error deleting input directory", "dir", feedInputDir, "err", err)
	} else {
		logging.Logger.Info("["+targetName+"] Compacting free_bike_status: deleted input directory", "dir", feedInputDir)
	}
	logging.Logger.Info("["+targetName+"] Compacting free_bike_status: completed", "files", len(files), "size_bytes", bikeParquetSizeBytes)
	return nil
}

func compactToTarGz(inputDir, outputDir string, feedName gbfs_types.FeedName, targetName string) {
	logging.Logger.Info("["+targetName+"] Compacting "+string(feedName)+" to tar.gz", "output_dir", outputDir, "input_dir", inputDir)

	var input_output_folders []struct {
		input  string
		output string
	}

	// Read the entries in the input target directory
	day_input_folders, err := os.ReadDir(inputDir)
	if err != nil {
		logging.Logger.Error("["+targetName+"] Compacting: failed to read input target directory", "inputTargetDirPath", inputDir, "err", err)
		return
	}

	for _, day_input_folder := range day_input_folders {
		if day_input_folder.IsDir() {
			// check if the date of the folder (yyy-mm-dd) is before today
			if day_input_folder.Name() >= time.Now().Format("2006-01-02") {
				logging.Logger.Info("["+targetName+"] Compacting: skipping folder (not before today)", "folder", day_input_folder.Name())
				continue
			}
			if day_input_folder.IsDir() {
				input_output_folders = append(input_output_folders, struct {
					input  string
					output string
				}{
					input:  filepath.Join(inputDir, day_input_folder.Name()),
					output: filepath.Join(outputDir, day_input_folder.Name()+".tar.gz"),
				})
			}

		}
	}

	logging.Logger.Info("["+targetName+"] Compacting "+string(feedName)+": found day folders", "count", len(input_output_folders))

	sem := make(chan struct{}, 8) // threadpool with 2 workers
	errCh := make(chan error, len(input_output_folders))

	for _, ioPair := range input_output_folders {
		sem <- struct{}{}
		go func(ioPair struct{ input, output string }) {
			defer func() { <-sem }()
			if err := compactDayToTarGz(ioPair.input, ioPair.output, targetName); err != nil {
				errCh <- fmt.Errorf("["+targetName+"] compacting "+string(feedName)+" failed for folder %s: %w", ioPair.input, err)
			} else {
				errCh <- nil
			}
		}(ioPair)
	}

	// Wait for all goroutines to finish
	for i := 0; i < len(input_output_folders); i++ {
		if err := <-errCh; err != nil {
			logging.Logger.Error("["+targetName+"] Compacting "+string(feedName)+": error during folder conversion", "err", err)
		}
	}

}

func compactDayToTarGz(inputDir, outputPath, targetName string) error {

	// Collect JSON files
	files := collectJsonFiles(inputDir)
	filepaths := make([]string, len(files))
	var totalUncompressedSize int64

	for i, file := range files {
		filepaths[i] = file.Path
		// Calculate total uncompressed size
		if info, err := os.Stat(file.Path); err == nil {
			totalUncompressedSize += info.Size()
		}
	}

	if len(files) == 0 {
		return fmt.Errorf("[Compactor] no JSON files found in %s", inputDir)
	}

	// Create output file if it doesn't exist
	if err := os.MkdirAll(filepath.Dir(outputPath), 0755); err != nil {
		return fmt.Errorf("[Compactor] error creating output directory: %w", err)
	}

	// Create a tar.gz file
	tarball, err := os.Create(outputPath)
	if err != nil {
		return fmt.Errorf("[Compactor] error creating tar.gz file: %w", err)
	}
	defer tarball.Close()

	err = createArchive(filepaths, tarball, inputDir, targetName)
	if err != nil {
		return fmt.Errorf("[Compactor] error creating archive: %w", err)
	}

	// Get compressed size and calculate compression ratio
	if info, err := os.Stat(outputPath); err == nil {
		compressedSize := info.Size()
		compressionRatio := float64(totalUncompressedSize) / float64(compressedSize)
		logging.Logger.Info("["+targetName+"] Compacting: completed tar.gz archive", "path", tarball.Name(), "size_bytes", compressedSize, "uncompressed_bytes", totalUncompressedSize, "compression_ratio", compressionRatio)
	} else {
		logging.Logger.Info("["+targetName+"] Compacting: completed tar.gz archive", "path", tarball.Name())
	}

	// Delete input directory after successful processing
	if err := os.RemoveAll(inputDir); err != nil {
		logging.Logger.Error("["+targetName+"] Compacting: error deleting input directory", "dir", inputDir, "err", err)
	} else {
		logging.Logger.Info("["+targetName+"] Compacting: deleted input directory", "dir", inputDir)
	}

	return nil
}

func createArchive(files []string, buf io.Writer, baseDir, targetName string) error {
	// Create new Writers for gzip and tar with optimal compression
	// These writers are chained. Writing to the tar writer will
	// write to the gzip writer which in turn will write to
	// the "buf" writer
	gw, err := gzip.NewWriterLevel(buf, gzip.BestCompression)
	if err != nil {
		return fmt.Errorf("[Compactor] error creating gzip writer: %w", err)
	}
	defer func() {
		if err := gw.Close(); err != nil {
			logging.Logger.Error("["+targetName+"] Compacting: error closing gzip writer", "err", err)
		}
	}()

	tw := tar.NewWriter(gw)
	defer func() {
		if err := tw.Close(); err != nil {
			logging.Logger.Error("["+targetName+"] Compacting: error closing tar writer", "err", err)
		}
	}()

	// Iterate over files and add them to the tar archive
	for i, file := range files {
		if i%100 == 0 && i > 0 {
			logging.Logger.Info("["+targetName+"] Compacting: archiving progress", "archived", i, "total", len(files))
		}

		err := addToArchive(tw, file, baseDir)
		if err != nil {
			logging.Logger.Error("["+targetName+"] Compacting: error adding file to archive", "file", file, "err", err)
			continue
		}
	}

	// Ensure all data is flushed to the archive
	if err := tw.Flush(); err != nil {
		return fmt.Errorf("[Compactor] error flushing tar writer: %w", err)
	}

	if err := gw.Flush(); err != nil {
		return fmt.Errorf("[Compactor] error flushing gzip writer: %w", err)
	}

	return nil
}

func addToArchive(tw *tar.Writer, filename string, baseDir string) error {
	// Open the file which will be written into the archive
	file, err := os.Open(filename)
	if err != nil {
		return err
	}
	defer file.Close()

	// Get FileInfo about our file providing file size, mode, etc.
	info, err := file.Stat()
	if err != nil {
		return err
	}

	// Create a tar Header from the FileInfo data
	header, err := tar.FileInfoHeader(info, info.Name())
	if err != nil {
		return err
	}

	// Use relative path from baseDir instead of absolute path
	// This ensures the archive has a clean directory structure
	relPath, err := filepath.Rel(baseDir, filename)
	if err != nil {
		return fmt.Errorf("[Compactor] error getting relative path: %w", err)
	}

	header.Name = relPath

	// Write file header to the tar archive
	err = tw.WriteHeader(header)
	if err != nil {
		return err
	}

	// Copy file content to tar archive
	_, err = io.Copy(tw, file)
	if err != nil {
		return err
	}

	return nil
}
