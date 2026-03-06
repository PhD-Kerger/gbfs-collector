package scraping

import (
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"mobility-data-scraper/internal/compactor"
	config "mobility-data-scraper/internal/config"
	"mobility-data-scraper/internal/logging"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hirochachacha/go-smb2"
	common "github.com/phd-kerger/gbfs-go-adapter/common"
	header_3_0 "github.com/phd-kerger/gbfs-go-adapter/models/v3.0/header"

	header_2_3 "github.com/phd-kerger/gbfs-go-adapter/models/v2.3/header"

	gbfs_3_0 "github.com/phd-kerger/gbfs-go-adapter/models/v3.0/gbfs"
	gbfs_versions_3_0 "github.com/phd-kerger/gbfs-go-adapter/models/v3.0/gbfs_versions"
	geofencing_zones_3_0 "github.com/phd-kerger/gbfs-go-adapter/models/v3.0/geofencing_zones"
	station_information_3_0 "github.com/phd-kerger/gbfs-go-adapter/models/v3.0/station_information"
	station_status_3_0 "github.com/phd-kerger/gbfs-go-adapter/models/v3.0/station_status"
	system_alerts_3_0 "github.com/phd-kerger/gbfs-go-adapter/models/v3.0/system_alerts"
	system_information_3_0 "github.com/phd-kerger/gbfs-go-adapter/models/v3.0/system_information"
	system_pricing_plans_3_0 "github.com/phd-kerger/gbfs-go-adapter/models/v3.0/system_pricing_plans"
	system_regions_3_0 "github.com/phd-kerger/gbfs-go-adapter/models/v3.0/system_regions"
	vehicle_status_3_0 "github.com/phd-kerger/gbfs-go-adapter/models/v3.0/vehicle_status"
	vehicle_types_3_0 "github.com/phd-kerger/gbfs-go-adapter/models/v3.0/vehicle_types"

	free_bike_status_2_3 "github.com/phd-kerger/gbfs-go-adapter/models/v2.3/free_bike_status"
	gbfs_2_3 "github.com/phd-kerger/gbfs-go-adapter/models/v2.3/gbfs"
	gbfs_versions_2_3 "github.com/phd-kerger/gbfs-go-adapter/models/v2.3/gbfs_versions"
	geofencing_zones_2_3 "github.com/phd-kerger/gbfs-go-adapter/models/v2.3/geofencing_zones"
	station_information_2_3 "github.com/phd-kerger/gbfs-go-adapter/models/v2.3/station_information"
	station_status_2_3 "github.com/phd-kerger/gbfs-go-adapter/models/v2.3/station_status"
	system_alerts_2_3 "github.com/phd-kerger/gbfs-go-adapter/models/v2.3/system_alerts"
	system_calendar_2_3 "github.com/phd-kerger/gbfs-go-adapter/models/v2.3/system_calendar"
	system_hours_2_3 "github.com/phd-kerger/gbfs-go-adapter/models/v2.3/system_hours"
	system_information_2_3 "github.com/phd-kerger/gbfs-go-adapter/models/v2.3/system_information"
	system_pricing_plans_2_3 "github.com/phd-kerger/gbfs-go-adapter/models/v2.3/system_pricing_plans"
	system_regions_2_3 "github.com/phd-kerger/gbfs-go-adapter/models/v2.3/system_regions"
	vehicle_types_2_3 "github.com/phd-kerger/gbfs-go-adapter/models/v2.3/vehicle_types"

	"context"

	"github.com/robfig/cron/v3"
)

type Version struct {
	Major int
	Minor int
}

// Convert string version to Version struct
func ParseVersion(versionStr string) (Version, error) {
	if versionStr == "" {
		versionStr = "1.0"
		fmt.Println("No version provided, defaulting to 1.0")
	}
	parts := strings.Split(versionStr, ".")
	if len(parts) != 2 {
		return Version{}, fmt.Errorf("invalid version format")
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return Version{}, fmt.Errorf("invalid major version")
	}
	minor, err := strconv.Atoi(parts[1])
	if err != nil {
		return Version{}, fmt.Errorf("invalid minor version")
	}
	return Version{Major: major, Minor: minor}, nil
}

var SupportedVersions = map[string]Version{
	"2.3": {Major: 2, Minor: 3},
	"3.0": {Major: 3, Minor: 0},
}

var (
	clientOnce sync.Once
	httpClient *http.Client
)

func getHTTPClient() *http.Client {
	clientOnce.Do(func() {
		tr := &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		}
		httpClient = &http.Client{Transport: tr}
	})
	return httpClient
}

func fetchFeedsFromGBFS(fetchUrl string, headers *map[string]string, targetName string) (*[]common.Feed, *Version, error) {
	req, err := http.NewRequest("GET", fetchUrl, nil)
	if err != nil {
		logging.Logger.Error("["+targetName+"] Fetching GBFS root: failed to create request", "url", fetchUrl, "err", err)
		return nil, nil, err
	}
	if headers != nil {
		for key, value := range *headers {
			req.Header.Set(key, value)
		}
	}
	resp, err := getHTTPClient().Do(req)
	if err != nil {
		logging.Logger.Error("["+targetName+"] Fetching GBFS root: failed to GET", "url", fetchUrl, "err", err)
		return nil, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		logging.Logger.Error("["+targetName+"] Fetching GBFS root: failed to read body", "url", fetchUrl, "err", err)
		return nil, nil, err
	}
	// Unmarshal the GBFS root
	var version_struct common.VersionStruct
	if err := json.Unmarshal(body, &version_struct); err != nil {
		logging.Logger.Error("["+targetName+"] Fetching GBFS root: failed to unmarshal GBFS root", "url", fetchUrl, "err", err)
		return nil, nil, err
	}
	// check if the gbfs_root contains a version field
	version_str := version_struct.Version
	if version_str == nil {
		logging.Logger.Warn("[" + targetName + "] Fetching GBFS root: no version found, defaulting to 1.0")
		defaultVersion := common.Version("1.0")
		version_str = &defaultVersion
	}
	version, err := ParseVersion(string(*version_str))
	if err != nil {
		logging.Logger.Error("["+targetName+"] Fetching GBFS root: failed to get version", "url", fetchUrl, "err", err)
		return nil, nil, err
	}
	var library_version Version
	versionStr := string(*version_str)
	if _, ok := SupportedVersions[versionStr]; !ok {
		// If the version is not supported, log a warning and check if an older version with the same major version is supported
		logging.Logger.Warn("["+targetName+"] Fetching GBFS root: unsupported GBFS version", "url", fetchUrl, "version", versionStr)
		// Check for older versions with the same major version
		for v := range SupportedVersions {
			if strings.HasPrefix(v, fmt.Sprintf("%d", version.Major)) {
				logging.Logger.Warn("["+targetName+"] Fetching GBFS root: found supported older version", "url", fetchUrl, "version", v)
				library_version = SupportedVersions[v]
			}
		}
	} else {
		library_version = SupportedVersions[versionStr]
	}
	switch library_version {
	case SupportedVersions["2.3"]:
		// Handle 2.3 specific logic
		var gbfsRoot gbfs_2_3.Gbfs
		if err := json.Unmarshal(body, &gbfsRoot); err != nil {
			logging.Logger.Error("["+targetName+"] Fetching GBFS root: failed to decode GBFS", "url", fetchUrl, "err", err)
			return nil, nil, err
		}
		logging.Logger.Info("["+targetName+"] Fetching GBFS root: success", "url", fetchUrl, "version", versionStr)
		for _, f := range gbfsRoot.Data {
			return &f.Feeds, &library_version, nil
		}
		logging.Logger.Error("["+targetName+"] Fetching GBFS root: no feeds found", "url", fetchUrl)
		return nil, nil, fmt.Errorf("[%s] no feeds found in GBFS root at %s", targetName, fetchUrl)

	case SupportedVersions["3.0"]:
		// Handle 3.0 specific logic
		var gbfsRoot gbfs_3_0.Gbfs
		if err := json.Unmarshal(body, &gbfsRoot); err != nil {
			logging.Logger.Error("["+targetName+"] Fetching GBFS root: failed to unmarshal GBFS", "url", fetchUrl, "err", err)
			return nil, nil, err
		}
		logging.Logger.Info("["+targetName+"] Fetching GBFS root: success", "url", fetchUrl, "version", versionStr)
		return &gbfsRoot.Data.Feeds, &library_version, nil
	default:
		return nil, nil, fmt.Errorf("[%s] unsupported GBFS version %s", targetName, versionStr)
	}
}

func SetupScrapingCronJobs(config *config.ScraperConfig) *cron.Cron {
	cronJobs := cron.New()
	for _, target := range config.Targets {
		feeds, library_version, err := fetchFeedsFromGBFS(target.BaseURL, target.Headers, target.Name)
		if err != nil {
			logging.Logger.Error("["+target.Name+"] Error fetching GBFS root", "target", target.Name, "err", err)
			continue
		}
		// Iterate over cron jobs defined for the target
		for cron_name := range target.Cron {
			found := false
			for _, feed := range *feeds {
				if feed.Name == cron_name {
					found = true
					cronExpr := target.Cron[cron_name]
					// Capture variables for closure
					targetCopy := target
					headers := target.Headers
					feedCopy := feed
					libraryVersionCopy := *library_version
					ctx := context.Background()
					ctx = context.WithValue(ctx, ctxKey("target_name"), targetCopy.Name)
					ctx = context.WithValue(ctx, ctxKey("feed_name"), feedCopy.Name)
					ctx = context.WithValue(ctx, ctxKey("library_version"), libraryVersionCopy)
					ctx = context.WithValue(ctx, ctxKey("headers"), headers)
					ctx = context.WithValue(ctx, ctxKey("dir_path"), config.OutputRootPathJSON+"/"+targetCopy.Name+"/"+string(feedCopy.Name))
					ctx = context.WithValue(ctx, ctxKey("feed_url"), feedCopy.URL)
					logging.Logger.Info("["+targetCopy.Name+"] Scheduling cron job", "feed", feedCopy.Name, "target", targetCopy.Name, "cron", cronExpr)
					ctxPtr := new(context.Context)
					*ctxPtr = ctx
					if _, err := cronJobs.AddFunc(cronExpr, func() {
						scrapeToFile(ctxPtr)
					}); err != nil {
						logging.Logger.Error("["+targetCopy.Name+"] Failed to schedule cron job", "feed", feedCopy.Name, "target", targetCopy.Name, "err", err)
					}
					break
				}
			}
			if !found {
				logging.Logger.Warn("["+target.Name+"] Feed not found in GBFS root", "feed", cron_name, "target", target.Name)
				continue
			}
		}
		// Add cron job for compression if specified
		logging.Logger.Info("["+target.Name+"] Setting up compactor cron job", "cron_expression", target.Compression_Cron)
		// Capture variables for closure
		_, err = cronJobs.AddFunc(target.Compression_Cron, func() {
			compactor.Compact(config.OutputRootPathJSON+"/"+target.Name, config.OutputRootPathParquet+"/"+target.Name)
		})
		if err != nil {
			logging.Logger.Error("["+target.Name+"] Failed to schedule compactor cron job", "err", err, "cron_expression", target.Compression_Cron)
			continue
		}

	}
	// Add cron job to move parquet files to samba share
	_, err := cronJobs.AddFunc(config.MoveParquetFilesToSambaShareCronExpression, func() {
		moveParquetFilesToSambaShare(config)
	})
	if err != nil {
		logging.Logger.Error("[Samba Move] Failed to schedule cron job for moving Parquet files to Samba share", "err", err, "cron_expression", config.MoveParquetFilesToSambaShareCronExpression)
	} else {
		logging.Logger.Info("[Samba Move] Scheduled cron job for moving Parquet files to Samba share", "cron_expression", config.MoveParquetFilesToSambaShareCronExpression)
	}
	cronJobs.Start()
	return cronJobs
}

func moveParquetFilesToSambaShare(config *config.ScraperConfig) {

	logging.Logger.Info("[Samba Move] Starting to move Parquet files to Samba share", "smb_address", config.SMBAddress, "smb_username", config.SMBUsername)
	conn, err := net.Dial("tcp", config.SMBAddress)
	if err != nil {
		logging.Logger.Error("[Samba Move] Error connecting to Samba server", "smb_address", config.SMBAddress, "err", err)
		return
	}
	defer conn.Close()

	d := &smb2.Dialer{
		Initiator: &smb2.NTLMInitiator{
			User:     config.SMBUsername,
			Password: config.SMBPassword,
			Domain:   config.SMBWorkgroup,
		},
	}

	s, err := d.Dial(conn)
	if err != nil {
		logging.Logger.Error("[Samba Move] Error dialing Samba server", "smb_address", config.SMBAddress, "err", err)
		return
	}
	defer s.Logoff()
	logging.Logger.Info("[Samba Move] Connected to Samba share", "smb_address", config.SMBAddress, "smb_username", config.SMBUsername)
	fs, err := s.Mount(config.SMBPathToMount)
	if err != nil {
		logging.Logger.Error("[Samba Move] Error mounting Samba share", "smb_path_to_mount", config.SMBPathToMount, "err", err)
		return
	}
	logging.Logger.Info("[Samba Move] Mounted Samba share", "smb_path_to_mount", config.SMBPathToMount)
	// move all files from output-parquet dir and sub dirs to the samba share (./docker-nextbike-scraper)
	outputPath := config.OutputRootPathParquet
	err = filepath.Walk(outputPath, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			logging.Logger.Error("[Samba Move] Error walking through output path", "path", path, "err", err)
			return err
		}
		if info.IsDir() {
			return nil // Skip directories
		}

		// Open the source file
		srcFile, err := os.Open(path)
		if err != nil {
			logging.Logger.Error("[Samba Move] Error opening source file", "src", path, "err", err)
			return err
		}
		defer srcFile.Close()

		// Compute the relative path from outputPath to the current file
		relPath, err := filepath.Rel(outputPath, path)
		if err != nil {
			logging.Logger.Error("[Samba Move] Error computing relative path", "base", outputPath, "target", path, "err", err)
			return err
		}
		fileTargetName := strings.SplitN(relPath, string(filepath.Separator), 2)[0]
		destPath := filepath.Join(config.SMBPathInsideMount, relPath)

		// Ensure the destination directory exists on the SMB share
		destDir := filepath.Dir(destPath)
		err = fs.MkdirAll(destDir, 0755)
		if err != nil {
			logging.Logger.Error("["+fileTargetName+"] Samba move: error creating directory on share", "dir", destDir, "err", err)
			return err
		}
		dstFile, err := fs.Create(destPath)
		if err != nil {
			logging.Logger.Error("["+fileTargetName+"] Samba move: error creating file on share", "dest", destPath, "err", err)
			return err
		}
		defer dstFile.Close()

		// Copy contents
		_, err = io.Copy(dstFile, srcFile)
		if err != nil {
			logging.Logger.Error("["+fileTargetName+"] Samba move: error copying file to share", "src", path, "dest", destPath, "err", err)
			return err
		}

		// Optionally remove the source file after copying
		err = os.Remove(path)
		if err != nil {
			logging.Logger.Error("["+fileTargetName+"] Samba move: error removing source file after moving", "src", path, "err", err)
			return err
		}

		logging.Logger.Info("["+fileTargetName+"] Samba move: moved file to share", "src", path, "dest", destPath)
		return nil
	})

	if err != nil {
		logging.Logger.Error("[Samba Move] Error walking through output path", "outputPath", outputPath, "err", err)
		return
	}
	logging.Logger.Info("[Samba Move] Finished moving Parquet files to Samba share", "smb_address", config.SMBAddress, "smb_username", config.SMBUsername)

}

func scrapeToFile(ctx *context.Context) {
	logging.Logger.Info("["+(*ctx).Value(ctxKey("target_name")).(string)+"] Starting to scrape feed", "feed", (*ctx).Value(ctxKey("feed_name")), "url", (*ctx).Value(ctxKey("feed_url")))
	req, errReq := http.NewRequestWithContext(*ctx, "GET", string((*ctx).Value(ctxKey("feed_url")).(common.URL)), nil)
	if errReq != nil {
		logging.Logger.Error("["+(*ctx).Value(ctxKey("target_name")).(string)+"] Failed to create HTTP request", "feed", (*ctx).Value(ctxKey("feed_name")), "url", (*ctx).Value(ctxKey("feed_url")), "err", errReq)
		return
	}
	// check for headers in context
	if (*ctx).Value(ctxKey("headers")) != nil {
		header_map, _ := (*ctx).Value(ctxKey("headers")).(*map[string]string)
		if header_map != nil {
			for key, value := range *header_map {
				req.Header.Set(key, value)
			}
		}
	}
	resp, err := getHTTPClient().Do(req)
	if err != nil {
		logging.Logger.Error("["+(*ctx).Value(ctxKey("target_name")).(string)+"] Failed to fetch feed with headers", "feed", (*ctx).Value(ctxKey("feed_name")), "url", (*ctx).Value(ctxKey("feed_url")), "err", err)
		return
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		logging.Logger.Error("["+(*ctx).Value(ctxKey("target_name")).(string)+"] Failed to read response body", "feed", (*ctx).Value(ctxKey("feed_name")), "err", err)
		return
	}

	switch (*ctx).Value(ctxKey("library_version")).(Version) {
	case SupportedVersions["2.3"]:
		var header header_2_3.HeaderStruct
		if err := json.Unmarshal(body, &header); err != nil {
			logging.Logger.Error("["+(*ctx).Value(ctxKey("target_name")).(string)+"] Failed to unmarshal header", "feed", (*ctx).Value(ctxKey("feed_name")), "err", err)
			return
		}
		// check if ctx contains last_updated
		if (*ctx).Value(ctxKey("last_updated")) != nil {
			lastUpdated, ok := (*ctx).Value(ctxKey("last_updated")).(common.PosixTimestamp)
			if !ok {
				logging.Logger.Error("["+(*ctx).Value(ctxKey("target_name")).(string)+"] Invalid last_updated value in context", "feed", (*ctx).Value(ctxKey("feed_name")))
				return
			}
			if header.LastUpdated == lastUpdated {
				logging.Logger.Info("["+(*ctx).Value(ctxKey("target_name")).(string)+"] Skipping feed update", "feed", (*ctx).Value(ctxKey("feed_name")), "last_updated", header.LastUpdated, "context_last_updated", lastUpdated, "size_bytes", len(body))
				return
			} else {
				*ctx = context.WithValue(*ctx, ctxKey("last_updated"), header.LastUpdated)
			}
		} else {
			*ctx = context.WithValue(*ctx, ctxKey("last_updated"), header.LastUpdated)
			logging.Logger.Info("["+(*ctx).Value(ctxKey("target_name")).(string)+"] No last_updated in context, setting to header value", "feed", (*ctx).Value(ctxKey("feed_name")), "last_updated", header.LastUpdated)
		}
	case SupportedVersions["3.0"]:
		var header header_3_0.HeaderStruct
		if err := json.Unmarshal(body, &header); err != nil {
			logging.Logger.Error("["+(*ctx).Value(ctxKey("target_name")).(string)+"] Failed to unmarshal header", "feed", (*ctx).Value(ctxKey("feed_name")), "err", err)
			return
		}
		// check if ctx contains last_updated
		if (*ctx).Value(ctxKey("last_updated")) != nil {
			lastUpdated, ok := (*ctx).Value(ctxKey("last_updated")).(time.Time)
			if !ok {
				logging.Logger.Error("["+(*ctx).Value(ctxKey("target_name")).(string)+"] Invalid last_updated value in context", "feed", (*ctx).Value(ctxKey("feed_name")))
				return
			}
			if header.LastUpdated.Equal(lastUpdated) {
				logging.Logger.Info("["+(*ctx).Value(ctxKey("target_name")).(string)+"] Skipping feed update", "feed", (*ctx).Value(ctxKey("feed_name")), "last_updated", header.LastUpdated, "context_last_updated", lastUpdated, "size_bytes", len(body))
				return
			} else {
				*ctx = context.WithValue(*ctx, ctxKey("last_updated"), header.LastUpdated)
			}
		} else {
			*ctx = context.WithValue(*ctx, ctxKey("last_updated"), header.LastUpdated)
			logging.Logger.Info("["+(*ctx).Value(ctxKey("target_name")).(string)+"] No last_updated in context, setting to header value", "feed", (*ctx).Value(ctxKey("feed_name")), "last_updated", header.LastUpdated)
		}
	}

	// Ensure directory exists
	if err := os.MkdirAll((*ctx).Value(ctxKey("dir_path")).(string)+"/"+time.Now().Format("2006-01-02"), 0755); err != nil {
		logging.Logger.Error("["+(*ctx).Value(ctxKey("target_name")).(string)+"] Failed to create directory", "dir", (*ctx).Value(ctxKey("dir_path")), "err", err)
		return
	}

	filename := fmt.Sprintf("%s/%s/%d.json", (*ctx).Value(ctxKey("dir_path")).(string), time.Now().Format("2006-01-02"), int(time.Now().Unix()/60)*60)

	// Unmarshal the feed based on the library version
	libraryVersion := (*ctx).Value(ctxKey("library_version")).(Version)
	libraryVersionStr := fmt.Sprintf("%d.%d", libraryVersion.Major, libraryVersion.Minor)
	feedName := (*ctx).Value(ctxKey("feed_name")).(common.FeedName)
	targetName := (*ctx).Value(ctxKey("target_name")).(string)
	version := common.Version(libraryVersionStr)
	var sizeBytes int64
	switch libraryVersion {
	case SupportedVersions["2.3"]:
		val, err := unmarshal20Feed(feedName, body)
		if err != nil {
			logging.Logger.Error("["+targetName+"] Failed to unmarshal feed", "targetName", targetName, "feed", feedName, "version", version, "err", err)
		}
		sizeBytes, err = saveFeedToFile(filename, val)
		if err != nil {
			logging.Logger.Error("["+targetName+"] Failed to save feed to file", "targetName", targetName, "feed", feedName, "file", filename, "err", err)
			return
		}
	case SupportedVersions["3.0"]:
		val, err := unmarshal30Feed(feedName, body)
		if err != nil {
			logging.Logger.Error("["+targetName+"] Failed to unmarshal feed", "targetName", targetName, "feed", feedName, "version", version, "err", err)
			return
		}
		sizeBytes, err = saveFeedToFile(filename, val)
		if err != nil {
			logging.Logger.Error("["+targetName+"] Failed to save feed to file", "targetName", targetName, "feed", feedName, "file", filename, "err", err)
			return
		}
	default:
		logging.Logger.Error("["+targetName+"] Unsupported library version", "feed", feedName, "version", libraryVersion, "err", err)
	}
	logging.Logger.Info("["+(*ctx).Value(ctxKey("target_name")).(string)+"] Successfully scraped feed to file", "feed", (*ctx).Value(ctxKey("feed_name")), "file", filename, "size_bytes", sizeBytes)
}

func unmarshal20Feed(feedName common.FeedName, body []byte) (any, error) {
	unmarshalFuncs := map[common.FeedName]func([]byte) (any, error){
		common.FeedName("system_information"): func(b []byte) (any, error) {
			var result system_information_2_3.SystemInformation
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("gbfs_versions"): func(b []byte) (any, error) {
			var result gbfs_versions_2_3.GbfsVersions
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("geofencing_zones"): func(b []byte) (any, error) {
			var result geofencing_zones_2_3.GeofencingZones
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("gbfs"): func(b []byte) (any, error) {
			var result gbfs_2_3.Gbfs
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("station_information"): func(b []byte) (any, error) {
			var result station_information_2_3.StationInformation
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("station_status"): func(b []byte) (any, error) {
			var result station_status_2_3.StationStatus
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("system_alerts"): func(b []byte) (any, error) {
			var result system_alerts_2_3.SystemAlerts
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("system_pricing_plans"): func(b []byte) (any, error) {
			var result system_pricing_plans_2_3.SystemPricingPlans
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("system_regions"): func(b []byte) (any, error) {
			var result system_regions_2_3.SystemRegions
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("vehicle_types"): func(b []byte) (any, error) {
			var result vehicle_types_2_3.VehicleTypes
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("free_bike_status"): func(b []byte) (any, error) {
			var result free_bike_status_2_3.FreeBikeStatus
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("system_calendar"): func(b []byte) (any, error) {
			var result system_calendar_2_3.SystemCalendar
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("system_hours"): func(b []byte) (any, error) {
			var result system_hours_2_3.SystemHours
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
	}
	if fn, ok := unmarshalFuncs[feedName]; ok {
		return fn(body)
	}
	logging.Logger.Error("Unsupported feed name", "feed", feedName)
	return nil, fmt.Errorf("unsupported feed name: %s", feedName)
}

func unmarshal30Feed(feedName common.FeedName, body []byte) (any, error) {
	unmarshalFuncs := map[common.FeedName]func([]byte) (any, error){
		common.FeedName("system_information"): func(b []byte) (any, error) {
			var result system_information_3_0.SystemInformation
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("gbfs_versions"): func(b []byte) (any, error) {
			var result gbfs_versions_3_0.GbfsVersions
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("geofencing_zones"): func(b []byte) (any, error) {
			var result geofencing_zones_3_0.GeofencingZones
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("gbfs"): func(b []byte) (any, error) {
			var result gbfs_3_0.Gbfs
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("station_information"): func(b []byte) (any, error) {
			var result station_information_3_0.StationInformation
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("station_status"): func(b []byte) (any, error) {
			var result station_status_3_0.StationStatus
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("system_alerts"): func(b []byte) (any, error) {
			var result system_alerts_3_0.SystemAlerts
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("system_pricing_plans"): func(b []byte) (any, error) {
			var result system_pricing_plans_3_0.SystemPricingPlans
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("system_regions"): func(b []byte) (any, error) {
			var result system_regions_3_0.SystemRegions
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("vehicle_status"): func(b []byte) (any, error) {
			var result vehicle_status_3_0.VehicleStatus
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
		common.FeedName("vehicle_types"): func(b []byte) (any, error) {
			var result vehicle_types_3_0.VehicleTypes
			if err := json.Unmarshal(b, &result); err != nil {
				return nil, err
			}
			return result, nil
		},
	}
	if fn, ok := unmarshalFuncs[feedName]; ok {
		return fn(body)
	}
	logging.Logger.Error("Unsupported feed name", "feed", feedName)
	return nil, fmt.Errorf("unsupported feed name: %s", feedName)
}

func saveFeedToFile(filename string, v interface{}) (int64, error) {
	f, err := os.Create(filename)
	if err != nil {
		logging.Logger.Error("Failed to create file", "file", filename, "err", err)
		return 0, fmt.Errorf("failed to create file: %w", err)
	}
	defer f.Close()
	data, err := json.Marshal(v)
	if err != nil {
		logging.Logger.Error("Failed to marshal feed to JSON", "file", filename, "err", err)
		return 0, fmt.Errorf("failed to marshal feed to JSON: %w", err)
	}
	n, err := f.Write(data)
	if err != nil {
		logging.Logger.Error("Failed to write feed to file", "file", filename, "err", err)
		return 0, fmt.Errorf("failed to write feed to file: %w", err)
	}
	return int64(n), nil
}

// ctxKey is a custom type for context keys to avoid collisions
// see https://golang.org/pkg/context/#WithValue
// and staticcheck SA1029
// Usage: ctxKey("feed_name")
type ctxKey string
