package sws

import (
	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
)

type Config struct {
	ServerURL       string          `json:"server_url"`
	Room            string          `json:"room"`
	Password        string          `json:"password"`
	Batch           bool            `json:"batch,omitempty"`
	Padding         bool            `json:"padding,omitempty"`
	AllowInsecureWS bool            `json:"allow_insecure_ws,omitempty"`
	UTLSProfile     string          `json:"utls_profile,omitempty"`
	UserID          string          `json:"user_id,omitempty"`
	Multiuser       bool            `json:"multiuser,omitempty"`
	Shape           Shape           `json:"shape,omitempty"`
	Users           []auth.UserSpec `json:"users,omitempty"`
}

func ApplyShapeOverrides(cfg *Config, adv app.Values) {
	shape := cfg.Shape
	if adv != nil {
		setInt := func(key string, dst *int) {
			if v, ok, err := adv.IntStrict(key); err == nil && ok {
				*dst = v
			}
		}
		setInt("shape_batch_window_ms", &shape.Batch.WindowMs)
		setInt("shape_batch_jitter_ms", &shape.Batch.JitterMs)
		setInt("shape_batch_max_bytes", &shape.Batch.MaxBytes)
		setInt("shape_pad_min_total_bytes", &shape.Padding.MinTotalBytes)
		setInt("shape_pad_max_extra_bytes", &shape.Padding.MaxExtraBytes)
		setInt("shape_ping_interval_ms", &shape.Pulse.PingIntervalMs)
		setInt("shape_read_idle_ms", &shape.Pulse.ReadIdleMs)
		setInt("shape_max_rate_kbps", &shape.Rate.MaxRateKBps)
		if shape.Padding.MinTotalBytes > 0 || shape.Padding.MaxExtraBytes > 0 {
			shape.Padding.SetEnabled(true)
		}
	}
	cfg.Shape = Normalize(shape)
}

func DefaultShape() Shape {
	return Shape{Rate: Rate{MaxRateKBps: shapeDefaults.Rate.MaxRateKBps}}
}
