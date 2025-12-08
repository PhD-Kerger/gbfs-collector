package config

import (
	"mobility-data-scraper/internal/logging"
	"os"

	"github.com/phd-kerger/gbfs-go-adapter/common"
	"gopkg.in/yaml.v3"
)

type ScraperConfig struct {
	Targets                                    []Target `yaml:"targets"`
	OutputRootPathJSON                         string   `yaml:"output_root_path_json"`
	OutputRootPathParquet                      string   `yaml:"output_root_path_parquet"`
	MoveParquetFilesToSambaShareCronExpression string   `yaml:"move_parquet_files_to_samba_share_cron_expression"`
	SMBUsername                                string   `yaml:"SMB_username"`
	SMBPassword                                string   `yaml:"SMB_password"`
	SMBWorkgroup                               string   `yaml:"SMB_workgroup"`
	SMBPathToMount                             string   `yaml:"SMB_path_to_mount"`
	SMBPathInsideMount                         string   `yaml:"SMB_path_inside_mount"` // Path inside the Samba share where the Parquet files will be stored
	SMBAddress                                 string   `yaml:"SMB_address"`
}

type Target struct {
	Name    string `yaml:"name"`
	BaseURL string `yaml:"baseurl"`
	// Cron maps GBFS feed names to their respective cron schedule strings.
	Cron             map[common.FeedName]string `yaml:"cron"`
	Headers          *map[string]string         `yaml:"headers,omitempty"`
	Compression_Cron string                     `yaml:"compression_cron"`
}

// LoadConfig reads a YAML configuration file from the given path and unmarshals it into a ScraperConfig struct.
// It returns a pointer to the ScraperConfig and an error if reading or unmarshalling fails.
func LoadConfig(path string) (*ScraperConfig, error) {
	configContent, err := os.ReadFile(path)
	if err != nil {
		logging.Logger.Error("Failed to read config file", "path", path, "err", err)
		return nil, err
	}

	var config ScraperConfig
	err = yaml.Unmarshal(configContent, &config)
	if err != nil {
		logging.Logger.Error("Failed to unmarshal config file", "path", path, "err", err)
		return nil, err
	}

	logging.Logger.Info("Config loaded", "path", path, "targets_loaded", len(config.Targets))
	return &config, nil
}
