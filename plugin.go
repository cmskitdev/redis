// Package redis implements export and import functionality between the
// github.com/notioncodes/client package and redis servers.
package redis

import (
	"context"
	"fmt"
	"time"

	"github.com/cmskitdev/client"
	"github.com/cmskitdev/plugins"
	"github.com/mateothegreat/go-multilog/multilog"
)

// Config is the configuration container for this plugin.
// This is flattened to work with the go-config library which doesn't handle embedded structs well.
type Config struct {
	// From plugins.Config
	Reporter        bool          `json:"reporter" yaml:"reporter"`
	RuntimeTimeout  time.Duration `json:"runtime_timeout" yaml:"runtime_timeout"`
	RequestDelay    time.Duration `json:"request_delay" yaml:"request_delay"`
	ContinueOnError bool          `json:"continue_on_error" yaml:"continue_on_error"`

	// Redis connection settings (from ClientConfig)
	Address  string `json:"address" yaml:"address"`
	Username string `json:"username" yaml:"username"`
	Password string `json:"password" yaml:"password"`
	Database int    `json:"database" yaml:"database"`

	// Key configuration (from ClientConfig)
	KeyPrefix    string `json:"key_prefix" yaml:"key_prefix"`
	KeySeparator string `json:"key_separator" yaml:"key_separator"`

	// Data settings (from ClientConfig)
	TTL         time.Duration `json:"ttl" yaml:"ttl"`
	PrettyJSON  bool          `json:"pretty_json" yaml:"pretty_json"`
	IncludeMeta bool          `json:"include_meta" yaml:"include_meta"`

	// Performance settings (from ClientConfig)
	Pipeline     bool          `json:"pipeline" yaml:"pipeline"`
	BatchSize    int           `json:"batch_size" yaml:"batch_size"`
	MaxRetries   int           `json:"max_retries" yaml:"max_retries"`
	RetryBackoff time.Duration `json:"retry_backoff" yaml:"retry_backoff"`

	// Redis plugin specific
	Workers int  `json:"workers" yaml:"workers"`
	Flush   bool `json:"flush" yaml:"flush"`
}

// Plugin is the plugin container.
type Plugin struct {
	bus          *plugins.EventBus[any]
	NotionClient *client.Client
	RedisClient  *Client
	Service      *Service
	Config       Config
	Flush        bool
}

func (p *Plugin) ID() string {
	return "redis"
}

type DataItem struct {
	ID   string `json:"id"`
	Data any    `json:"data"`
}

func (p *Plugin) Handlers() map[plugins.Event]plugins.EventHandler[any] {
	handlers := map[plugins.Event]plugins.EventHandler[any]{
		plugins.EventInit: func(msg plugins.Message) error {
			return nil
		},
		plugins.EventShutdown: func(msg plugins.Message) error {
			return nil
		},
		plugins.EventMessage: func(msg plugins.Message) error {
			data := msg.Data.(DataItem)
			fmt.Printf("Received message: %v\n", data)
			return nil
		},
	}
	return handlers
}

func (p *Plugin) Init() (plugins.PluginRegistration, error) {
	multilog.Debug("plugins.redis.plugin.Init", "initializing redis plugin", map[string]interface{}{
		"plugin": p.ID(),
	})
	return plugins.PluginRegistration{
		Events: []plugins.Event{plugins.EventInit},
	}, nil
}

func (p *Plugin) Receive(e plugins.Event) {
	fmt.Printf("Received event: %s\n", e)
	switch e {
	case plugins.EventInit:
		p.Init()
	}
}

// NewPlugin creates a new Redis plugin.
//
// Arguments:
// - config: The Redis plugin configuration.
//
// Returns:
// - The Redis plugin instance.
// - An error if plugin initialization fails.
func NewPlugin(pluginConfig Config, bus *plugins.EventBus[any]) (plugins.Plugin[any], error) {
	plugin := &Plugin{
		bus: bus,
		// Base:         *plugin.NewPlugin(pluginConfig.Config),
		Config: pluginConfig,
	}

	redisClient, err := NewRedisClient(context.Background(), plugin)
	if err != nil {
		return nil, fmt.Errorf("failed to create Redis client: %w", err)
	}

	if err := redisClient.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping Redis: %w", err)
	}

	plugin.RedisClient = redisClient

	// Create a new Redis service
	plugin.Service, err = NewService(plugin)
	if err != nil {
		return nil, fmt.Errorf("failed to create Redis service: %w", err)
	}

	return plugin, nil
}
