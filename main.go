package main

import (
	"mobility-data-scraper/internal/config"
	"mobility-data-scraper/internal/logging"
	"mobility-data-scraper/internal/scraping"
	"os"

	"github.com/fsnotify/fsnotify"
)

const configFilePath = "values.yaml"

func main() {
	if err := logging.SetupLogger("./log"); err != nil {
		os.Exit(1)
	}
	logger := logging.Logger

	currentConfig, err := config.LoadConfig(configFilePath)
	if err != nil {
		logger.Error("[Scraper] Error loading config", "err", err)
		os.Exit(1)
	}
	logger.Info("[Scraper] Loaded config", "targets", len(currentConfig.Targets))
	logger.Info("[Scraper] Root path", "path", currentConfig.OutputRootPathJSON)

	cronJobs := scraping.SetupScrapingCronJobs(currentConfig)
	logger.Info("[Scraper] Cron jobs started")
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		logger.Error("[Scraper] Failed to create watcher", "err", err)
		os.Exit(1)
	}
	defer watcher.Close()

	err = watcher.Add(configFilePath)
	if err != nil {
		logger.Error("[Scraper] Failed to add config file to watcher", "err", err)
		os.Exit(1)
	}

	go func() {
		for {
			select {
			case event, ok := <-watcher.Events:
				if !ok {
					return
				}
				if event.Op&fsnotify.Write == fsnotify.Write {
					logger.Info("[Scraper] Config file changed", "file", event.Name)
					newConfig, err := config.LoadConfig(configFilePath)
					if err != nil {
						logger.Error("[Scraper] Error reloading config", "err", err)
						continue
					}
					logger.Info("[Scraper] Config reloaded successfully, restarting cron jobs...")
					stopCtx := cronJobs.Stop()
					<-stopCtx.Done()
					logger.Info("[Scraper] Stopped existing cron jobs...")
					cronJobs = scraping.SetupScrapingCronJobs(newConfig)
					logger.Info("[Scraper] Restarted cron jobs with new configuration.")
				}
			case err, ok := <-watcher.Errors:
				if !ok {
					return
				}
				logger.Error("[Scraper] Error watching config file", "err", err)
			}
		}
	}()
	// Block forever to keep the main goroutine alive while the watcher goroutine runs.
	select {}
}

// func main() {
// 	if err := logging.SetupLogger("./log"); err != nil {
// 		os.Exit(1)
// 	}
// 	logger := logging.Logger

// 	inputTargetDirPath := "/home/daniel/Desktop/Promotion/gbfs-collector/output-json/Lime_Stuttgart"
// 	outputTargetDirPath := "/home/daniel/Desktop/Promotion/gbfs-collector/output/"
// 	logger.Info("[Scraper] Starting compaction process", "input_dir", inputTargetDirPath, "output_dir", outputTargetDirPath)
// 	compactor.Compact(inputTargetDirPath, outputTargetDirPath)
// 	logger.Info("[Scraper] Compaction process completed")
// }
