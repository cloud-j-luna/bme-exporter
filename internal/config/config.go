package config

import (
	"fmt"
	"strings"

	"github.com/spf13/viper"
)

type Config struct {
	ChainID                string `mapstructure:"chain_id"`
	RPCEndpoint            string `mapstructure:"rpc_endpoint"`
	RESTEndpoint           string `mapstructure:"rest_endpoint"`
	WebSocketEndpoint      string `mapstructure:"websocket_endpoint"`
	PrometheusAddress      string `mapstructure:"prometheus_address"`
	StartHeight            int64  `mapstructure:"start_height"`
	ReconnectInterval      int    `mapstructure:"reconnect_interval"`
	MaxReconnectDelay      int    `mapstructure:"max_reconnect_delay"`
	MaxConsecutiveFailures int    `mapstructure:"max_consecutive_failures"`
	LogLevel               string `mapstructure:"log_level"`
	InsecureSkipVerify     bool   `mapstructure:"insecure_skip_verify"`
}

func DefaultConfig() *Config {
	return &Config{
		ChainID:                "testnet-8",
		RPCEndpoint:            "https://testnetrpc.akashnet.net:443",
		RESTEndpoint:           "https://testnetapi.akashnet.net",
		WebSocketEndpoint:      "wss://testnetrpc.akashnet.net/websocket",
		PrometheusAddress:      ":9090",
		StartHeight:            0,
		ReconnectInterval:      5,
		MaxReconnectDelay:      60,
		MaxConsecutiveFailures: 5,
		LogLevel:               "info",
		InsecureSkipVerify:     false,
	}
}

func Load() (*Config, error) {
	cfg := DefaultConfig()

	viper.SetConfigName("config")
	viper.SetConfigType("yaml")
	viper.AddConfigPath(".")
	viper.AddConfigPath("$HOME/.bme-exporter")
	viper.AddConfigPath("/etc/bme-exporter")

	viper.SetEnvPrefix("BME")
	viper.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	viper.AutomaticEnv()

	if err := viper.ReadInConfig(); err != nil {
		if _, ok := err.(viper.ConfigFileNotFoundError); !ok {
			return nil, fmt.Errorf("failed to read config file: %w", err)
		}
	}

	if err := viper.Unmarshal(cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}

	return cfg, nil
}

func (c *Config) Validate() error {
	if c.ChainID == "" {
		return fmt.Errorf("chain_id is required")
	}
	if c.RPCEndpoint == "" && c.WebSocketEndpoint == "" {
		return fmt.Errorf("either rpc_endpoint or websocket_endpoint is required")
	}
	if c.PrometheusAddress == "" {
		return fmt.Errorf("prometheus_address is required")
	}
	return nil
}
